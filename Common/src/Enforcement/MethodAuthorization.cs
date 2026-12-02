// This file is part of the ArmoniK project
// 
// Copyright (C) ANEO, 2021-2026. All rights reserved.
// 
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published
// by the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
// 
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY, without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
// 
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <http://www.gnu.org/licenses/>.

using System;
using System.Collections.Generic;
using System.Linq;

using ArmoniK.Api.gRPC.V1;
using ArmoniK.Api.gRPC.V1.Events;
using ArmoniK.Api.gRPC.V1.Partitions;
using ArmoniK.Api.gRPC.V1.Results;
using ArmoniK.Api.gRPC.V1.Sessions;
using ArmoniK.Api.gRPC.V1.Submitter;
using ArmoniK.Api.gRPC.V1.Tasks;
using ArmoniK.Core.Authorization;
using ArmoniK.Core.Common.gRPC.Services;

using Grpc.Core;
using Grpc.Reflection;

using CreateSessionRequest = ArmoniK.Api.gRPC.V1.Sessions.CreateSessionRequest;
using FilterField = ArmoniK.Api.gRPC.V1.Tasks.FilterField;
using Filters = ArmoniK.Api.gRPC.V1.Tasks.Filters;

namespace ArmoniK.Core.Common.Enforcement;

/// <summary>
///   How a method is authorized
/// </summary>
public enum RuleKind
{
  /// <summary>Decided on the sessions the request resolves to</summary>
  Session,

  /// <summary>Decided once per partition the created session declares</summary>
  SessionCreation,

  /// <summary>Decided on one partition</summary>
  Partition,

  /// <summary>
  ///   Returns what the caller holds the permission on: sessions and partitions filtered by the handler, tasks and
  ///   results decided on the sessions their filter names, and refused when it names none, unless the permission is held
  ///   across the cluster
  /// </summary>
  Listing,

  /// <summary>Requires a credential and a grant naming the caller or one of its roles</summary>
  Admission,

  /// <summary>Requires a credential only</summary>
  Credential,

  /// <summary>Not supported while authorization is enabled, the rule of any method missing from the table</summary>
  Unsupported,

  /// <summary>Served without authentication nor authorization: the services outside the API, such as reflection</summary>
  NoAuthorization,
}

/// <summary>
///   What a listing returns
/// </summary>
public enum ListingTarget
{
  /// <summary>Sessions</summary>
  Sessions,

  /// <summary>Tasks</summary>
  Tasks,

  /// <summary>Results</summary>
  Results,

  /// <summary>Applications, aggregated over tasks</summary>
  Applications,

  /// <summary>Partitions</summary>
  Partitions,
}

/// <summary>
///   What a request names
/// </summary>
/// <param name="SessionId">Session named by the request, null when none</param>
/// <param name="TaskIds">Tasks the request acts on</param>
/// <param name="ResultIds">Results the request acts on</param>
/// <param name="ReferencedResultIds">Results the request uses, which must belong to <paramref name="SessionId" /></param>
/// <param name="Partition">Partition the request acts on</param>
public sealed record RequestTargets(string?                     SessionId,
                                    IReadOnlyCollection<string> TaskIds,
                                    IReadOnlyCollection<string> ResultIds,
                                    IReadOnlyCollection<string> ReferencedResultIds,
                                    string?                     Partition = null)
{
  /// <summary>
  ///   Sessions a listing names, each decided on, none constraining the tasks and results named next to them
  /// </summary>
  public IReadOnlyCollection<string> ListedSessionIds { get; init; } = [];

  /// <summary>A request naming one session</summary>
  public static RequestTargets OfSession(string sessionId)
    => new(sessionId,
           [],
           [],
           []);

  /// <summary>A request naming tasks</summary>
  public static RequestTargets OfTasks(IEnumerable<string> taskIds)
    => new(null,
           taskIds.ToList(),
           [],
           []);

  /// <summary>A request naming results, possibly within a declared session</summary>
  public static RequestTargets OfResults(string?             sessionId,
                                         IEnumerable<string> resultIds)
    => new(string.IsNullOrEmpty(sessionId)
             ? null
             : sessionId,
           [],
           resultIds.ToList(),
           []);

  /// <summary>A listing naming sessions, tasks and results, which its filter confines it to</summary>
  public static RequestTargets OfListing(IEnumerable<string> sessionIds,
                                         IEnumerable<string> taskIds,
                                         IEnumerable<string> resultIds)
    => new(null,
           taskIds.ToList(),
           resultIds.ToList(),
           [])
       {
         ListedSessionIds = sessionIds.ToList(),
       };
}

/// <summary>
///   How a method is authorized
/// </summary>
/// <param name="Kind">How the method is authorized</param>
/// <param name="Permissions">Permissions the method requires, all of them</param>
/// <param name="Extract">
///   What the request names, for <see cref="RuleKind.Session" /> and <see cref="RuleKind.Partition" />
/// </param>
/// <param name="Listing">What the listing returns, for <see cref="RuleKind.Listing" /></param>
/// <param name="Precondition">Precondition the method carries</param>
/// <param name="Creation">
///   Partitions declared and partition of the default task options, for
///   <see cref="RuleKind.SessionCreation" />
/// </param>
/// <param name="ListedTargets">
///   Sessions, tasks or results the filter of the request confines a listing of tasks or results to, null when a
///   branch of the filter names none of them, for <see cref="RuleKind.Listing" />
/// </param>
/// <param name="KeepsResults">
///   Whether the handler reads the results the request names, which the decision then reads whole and leaves to it
/// </param>
/// <param name="Instead">What to call instead, for <see cref="RuleKind.Unsupported" /></param>
public sealed record MethodRule(RuleKind                                                                   Kind,
                                IReadOnlyList<Permission>                                                  Permissions,
                                Func<object, RequestTargets>?                                              Extract       = null,
                                ListingTarget                                                              Listing       = ListingTarget.Sessions,
                                Precondition                                                               Precondition  = Precondition.None,
                                Func<object, (IReadOnlyCollection<string> Declared, string? TaskOptions)>? Creation      = null,
                                Func<object, RequestTargets?>?                                             ListedTargets = null,
                                bool                                                                       KeepsResults  = false,
                                string?                                                                    Instead       = null)
{
  /// <summary>
  ///   Whether deciding reads the request, so that a request stream is decided on its first message rather than before
  ///   the handler runs
  /// </summary>
  public bool ReadsRequest
    => Extract is not null || Creation is not null || ListedTargets is not null;
}

/// <summary>
///   The authorization rule of every method of the control plane
/// </summary>
public static class MethodAuthorization
{
  private static readonly Dictionary<(string Service, string Method), MethodRule> RulesByMethod = new()
                                                                                                  {
                                                                                                    // Sessions
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.CreateSession))] =
                                                                                                      new MethodRule(RuleKind.SessionCreation,
                                                                                                                     [Permission.SessionCreate],
                                                                                                                     Creation: request =>
                                                                                                                               {
                                                                                                                                 var r = (CreateSessionRequest)request;
                                                                                                                                 return (r.PartitionIds,
                                                                                                                                         r.DefaultTaskOption
                                                                                                                                          ?.PartitionId);
                                                                                                                               }),
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.GetSession))] =
                                                                                                      OnSession<GetSessionRequest>(r => r.SessionId,
                                                                                                                                   Permission.SessionRead),
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.ListSessions))] =
                                                                                                      Listing(ListingTarget.Sessions,
                                                                                                              Permission.SessionRead),
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.CancelSession))] =
                                                                                                      OnSession<CancelSessionRequest>(r => r.SessionId,
                                                                                                                                      Permission.SessionCancel),
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.PauseSession))] =
                                                                                                      OnSession<PauseSessionRequest>(r => r.SessionId,
                                                                                                                                     Permission.SessionPause),
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.ResumeSession))] =
                                                                                                      OnSession<ResumeSessionRequest>(r => r.SessionId,
                                                                                                                                      Permission.SessionResume),
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.CloseSession))] =
                                                                                                      OnSession<CloseSessionRequest>(r => r.SessionId,
                                                                                                                                     Permission.SessionClose),
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.PurgeSession))] =
                                                                                                      OnSession<PurgeSessionRequest>(r => r.SessionId,
                                                                                                                                     Permission.SessionPurge),
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.DeleteSession))] =
                                                                                                      OnSession<DeleteSessionRequest>(r => r.SessionId,
                                                                                                                                      Permission.SessionDelete),
                                                                                                    [(nameof(GrpcSessionsService),
                                                                                                      nameof(GrpcSessionsService.StopSubmission))] =
                                                                                                      OnSession<StopSubmissionRequest>(r => r.SessionId,
                                                                                                                                       Permission.SessionStopSubmission),

                                                                                                    // Tasks
                                                                                                    [(nameof(GrpcTasksService), nameof(GrpcTasksService.GetTask))] =
                                                                                                      OnRequest<GetTaskRequest>(r => RequestTargets.OfTasks([r.TaskId]),
                                                                                                                                Permission.TaskRead),
                                                                                                    [(nameof(GrpcTasksService), nameof(GrpcTasksService.ListTasks))] =
                                                                                                      Listing<ListTasksRequest>(ListingTarget.Tasks,
                                                                                                                                r => ListedTargets(r.Filters),
                                                                                                                                Permission.TaskRead),
                                                                                                    [(nameof(GrpcTasksService),
                                                                                                      nameof(GrpcTasksService.ListTasksDetailed))] =
                                                                                                      Listing<ListTasksRequest>(ListingTarget.Tasks,
                                                                                                                                r => ListedTargets(r.Filters),
                                                                                                                                Permission.TaskRead),
                                                                                                    [(nameof(GrpcTasksService),
                                                                                                      nameof(GrpcTasksService.CountTasksByStatus))] =
                                                                                                      Listing<CountTasksByStatusRequest>(ListingTarget.Tasks,
                                                                                                                                         r => ListedTargets(r.Filters),
                                                                                                                                         Permission.TaskRead),
                                                                                                    [(nameof(GrpcTasksService), nameof(GrpcTasksService.GetResultIds))] =
                                                                                                      OnRequest<GetResultIdsRequest>(r => RequestTargets
                                                                                                                                       .OfTasks(r.TaskId),
                                                                                                                                     Permission.TaskRead),
                                                                                                    [(nameof(GrpcTasksService), nameof(GrpcTasksService.CancelTasks))] =
                                                                                                      // The summaries of the tasks are answered, their errors included
                                                                                                      OnRequest<CancelTasksRequest>(r => RequestTargets
                                                                                                                                      .OfTasks(r.TaskIds),
                                                                                                                                    Permission.TaskCancel,
                                                                                                                                    Permission.TaskRead),
                                                                                                    [(nameof(GrpcTasksService), nameof(GrpcTasksService.SubmitTasks))] =
                                                                                                      OnRequest<SubmitTasksRequest>(r => new RequestTargets(r.SessionId,
                                                                                                                                                            [],
                                                                                                                                                            [],
                                                                                                                                                            r.TaskCreations
                                                                                                                                                             .SelectMany(creation
                                                                                                                                                                           => creation
                                                                                                                                                                              .DataDependencies
                                                                                                                                                                              .Concat(creation
                                                                                                                                                                                        .ExpectedOutputKeys)
                                                                                                                                                                              .Append(creation
                                                                                                                                                                                        .PayloadId))
                                                                                                                                                             .ToList()),
                                                                                                                                    Permission.TaskSubmit),

                                                                                                    // Results
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.GetResult))] =
                                                                                                      OnRequest<GetResultRequest>(r => RequestTargets.OfResults(null,
                                                                                                                                  [
                                                                                                                                    r.ResultId,
                                                                                                                                  ]),
                                                                                                                                  Permission.DataRead) with
                                                                                                      {
                                                                                                        KeepsResults = true,
                                                                                                      },
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.GetOwnerTaskId))] =
                                                                                                      OnRequest<GetOwnerTaskIdRequest>(r => RequestTargets
                                                                                                                                         .OfResults(r.SessionId,
                                                                                                                                                    r.ResultId),
                                                                                                                                       Permission.DataRead) with
                                                                                                      {
                                                                                                        KeepsResults = true,
                                                                                                      },
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.ListResults))] =
                                                                                                      Listing<ListResultsRequest>(ListingTarget.Results,
                                                                                                                                  r => ListedTargets(r.Filters),
                                                                                                                                  Permission.DataRead),
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.CreateResultsMetaData))] =
                                                                                                      OnSession<CreateResultsMetaDataRequest>(r => r.SessionId,
                                                                                                                                              Permission.DataDeclare),
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.CreateResults))] =
                                                                                                      OnSession<CreateResultsRequest>(r => r.SessionId,
                                                                                                                                      Permission.DataDeclare,
                                                                                                                                      Permission.DataProvide),
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.UploadResultData))] =
                                                                                                      OnRequest<UploadResultDataRequest>(UploadTargets,
                                                                                                                                         Permission.DataProvide),
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.ImportResultsData))] =
                                                                                                      OnRequest<ImportResultsDataRequest>(r => RequestTargets
                                                                                                                                            .OfResults(r.SessionId,
                                                                                                                                                       r.Results
                                                                                                                                                        .Select(result
                                                                                                                                                                  => result
                                                                                                                                                                    .ResultId)),
                                                                                                                                          Permission.DataImport),
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.DownloadResultData))] =
                                                                                                      OnRequest<DownloadResultDataRequest>(r => RequestTargets
                                                                                                                                             .OfResults(r.SessionId,
                                                                                                                                                        [r.ResultId]),
                                                                                                                                           Permission.DataDownload) with
                                                                                                      {
                                                                                                        KeepsResults = true,
                                                                                                      },
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.DeleteResultsData))] =
                                                                                                      OnRequest<DeleteResultsDataRequest>(r => RequestTargets
                                                                                                                                            .OfResults(r.SessionId,
                                                                                                                                                       r.ResultId),
                                                                                                                                          Permission.DataDelete),
                                                                                                    [(nameof(GrpcResultsService),
                                                                                                      nameof(GrpcResultsService.GetServiceConfiguration))] =
                                                                                                      new MethodRule(RuleKind.Admission,
                                                                                                                     []),

                                                                                                    // Events
                                                                                                    [(nameof(GrpcEventsService), nameof(GrpcEventsService.GetEvents))] =
                                                                                                      OnSession<EventSubscriptionRequest>(r => r.SessionId,
                                                                                                                                          Permission.EventWatch),

                                                                                                    // Partitions
                                                                                                    [(nameof(GrpcPartitionsService),
                                                                                                      nameof(GrpcPartitionsService.GetPartition))] =
                                                                                                      new MethodRule(RuleKind.Partition,
                                                                                                                     [Permission.PartitionRead],
                                                                                                                     request => new RequestTargets(null,
                                                                                                                                                   [],
                                                                                                                                                   [],
                                                                                                                                                   [],
                                                                                                                                                   ((GetPartitionRequest)
                                                                                                                                                     request).Id)),
                                                                                                    [(nameof(GrpcPartitionsService),
                                                                                                      nameof(GrpcPartitionsService.ListPartitions))] =
                                                                                                      Listing(ListingTarget.Partitions,
                                                                                                              Permission.PartitionRead),

                                                                                                    // Applications
                                                                                                    [(nameof(GrpcApplicationsService),
                                                                                                      nameof(GrpcApplicationsService.ListApplications))] =
                                                                                                      Listing(ListingTarget.Applications,
                                                                                                              Permission.TaskRead),

                                                                                                    // Legacy submitter
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.CreateSession))] =
                                                                                                      new MethodRule(RuleKind.SessionCreation,
                                                                                                                     [Permission.SessionCreate],
                                                                                                                     Creation: request =>
                                                                                                                               {
                                                                                                                                 var r =
                                                                                                                                   (Api.gRPC.V1.Submitter.
                                                                                                                                     CreateSessionRequest)request;
                                                                                                                                 return (r.PartitionIds,
                                                                                                                                         r.DefaultTaskOption
                                                                                                                                          ?.PartitionId);
                                                                                                                               }),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.CancelSession))] =
                                                                                                      OnSession<Session>(r => r.Id,
                                                                                                                         Permission.SessionCancel),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.CreateSmallTasks))] =
                                                                                                      OnRequest<CreateSmallTaskRequest>(r => new
                                                                                                                                          RequestTargets(r.SessionId,
                                                                                                                                                         [],
                                                                                                                                                         [],
                                                                                                                                                         r.TaskRequests
                                                                                                                                                          .SelectMany(task
                                                                                                                                                                        => task
                                                                                                                                                                           .DataDependencies
                                                                                                                                                                           .Concat(task
                                                                                                                                                                                     .ExpectedOutputKeys))
                                                                                                                                                          .ToList()),
                                                                                                                                        Permission.TaskSubmit,
                                                                                                                                        Permission.DataDeclare,
                                                                                                                                        Permission.DataProvide),
                                                                                                    // Its dependencies arrive within the stream: not supported while authorization is enabled
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.CreateLargeTasks))] =
                                                                                                      Unsupported("submit tasks with Tasks.SubmitTasks"),
                                                                                                    // Their filters may name no session or several: not supported while authorization is enabled
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.CancelTasks))] =
                                                                                                      Unsupported("cancel tasks with Tasks.CancelTasks"),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.CountTasks))] =
                                                                                                      Unsupported("count tasks with Tasks.CountTasksByStatus"),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.ListTasks))] =
                                                                                                      Unsupported("list tasks with Tasks.ListTasks"),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.WaitForCompletion))] =
                                                                                                      Unsupported("follow tasks with Events.GetEvents"),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.ListSessions))] =
                                                                                                      Unsupported("list sessions with Sessions.ListSessions"),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.TryGetResultStream))] =
                                                                                                      // The error and status of the task producing a result not completed are answered
                                                                                                      OnRequest<ResultRequest>(r => RequestTargets.OfResults(r.Session,
                                                                                                                               [
                                                                                                                                 r.ResultId,
                                                                                                                               ]),
                                                                                                                               Permission.DataDownload,
                                                                                                                               Permission.TaskRead),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.WaitForAvailability))] =
                                                                                                      // The error of the task producing an aborted result is answered
                                                                                                      OnRequest<ResultRequest>(r => RequestTargets.OfResults(r.Session,
                                                                                                                               [
                                                                                                                                 r.ResultId,
                                                                                                                               ]),
                                                                                                                               Permission.DataRead,
                                                                                                                               Permission.TaskRead),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.TryGetTaskOutput))] =
                                                                                                      OnRequest<TaskOutputRequest>(r => new
                                                                                                                                     RequestTargets(string
                                                                                                                                                      .IsNullOrEmpty(r.Session)
                                                                                                                                                      ? null
                                                                                                                                                      : r.Session,
                                                                                                                                                    [r.TaskId],
                                                                                                                                                    [],
                                                                                                                                                    []),
                                                                                                                                   Permission.TaskRead),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.GetTaskStatus))] =
                                                                                                      OnRequest<GetTaskStatusRequest>(r => RequestTargets
                                                                                                                                        .OfTasks(r.TaskIds),
                                                                                                                                      Permission.TaskRead),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.GetResultStatus))] =
                                                                                                      OnRequest<GetResultStatusRequest>(r => RequestTargets
                                                                                                                                          .OfResults(r.SessionId,
                                                                                                                                                     r.ResultIds),
                                                                                                                                        Permission.DataRead),
                                                                                                    [(nameof(GrpcSubmitterService),
                                                                                                      nameof(GrpcSubmitterService.GetServiceConfiguration))] =
                                                                                                      new MethodRule(RuleKind.Admission,
                                                                                                                     []),

                                                                                                    // Without resource
                                                                                                    [(nameof(GrpcAuthService), nameof(GrpcAuthService.GetCurrentUser))] =
                                                                                                      new MethodRule(RuleKind.Credential,
                                                                                                                     []),
                                                                                                    [(nameof(GrpcVersionsService),
                                                                                                      nameof(GrpcVersionsService.ListVersions))] =
                                                                                                      new MethodRule(RuleKind.Credential,
                                                                                                                     []),
                                                                                                    [(nameof(GrpcHealthChecksService),
                                                                                                      nameof(GrpcHealthChecksService.CheckHealth))] =
                                                                                                      new MethodRule(RuleKind.Admission,
                                                                                                                     []),
                                                                                                  };

  private static readonly MethodRule NoAuthorizationRule = new(RuleKind.NoAuthorization,
                                                               []);

  private static readonly MethodRule MissingRule = new(RuleKind.Unsupported,
                                                       []);

  /// <summary>
  ///   Every rule, by service and method
  /// </summary>
  public static IReadOnlyDictionary<(string Service, string Method), MethodRule> Rules
    => RulesByMethod;

  /// <summary>
  ///   The services whose methods must all have a rule
  /// </summary>
  public static IReadOnlyList<Type> Services { get; } =
  [
    typeof(GrpcSessionsService), typeof(GrpcTasksService), typeof(GrpcResultsService), typeof(GrpcEventsService), typeof(GrpcPartitionsService),
    typeof(GrpcApplicationsService), typeof(GrpcAuthService), typeof(GrpcVersionsService), typeof(GrpcHealthChecksService), typeof(GrpcSubmitterService),
  ];

  /// <summary>
  ///   The services outside the API, served without authorization: a service mapped later is unsupported until it gets rules
  /// </summary>
  private static IReadOnlyList<Type> ServedWithoutAuthorization { get; } = [typeof(ReflectionServiceImpl)];

  /// <summary>
  ///   The rule of a method. Every method has one: a method missing from the table is refused
  /// </summary>
  /// <param name="service">Name of the service class</param>
  /// <param name="method">Name of the method</param>
  /// <returns>
  ///   The rule of the table; <see cref="RuleKind.NoAuthorization" /> for a service served without authorization;
  ///   <see cref="RuleKind.Unsupported" />, which refuses the call, for any other method
  /// </returns>
  public static MethodRule For(string service,
                               string method)
  {
    if (RulesByMethod.TryGetValue((service, method),
                                  out var rule))
    {
      return rule;
    }

    return ServedWithoutAuthorization.Any(type => type.Name == service)
             ? NoAuthorizationRule
             : MissingRule;
  }

  private static MethodRule Unsupported(string instead)
    => new(RuleKind.Unsupported,
           [],
           Instead: instead);

  private static MethodRule OnSession<TRequest>(Func<TRequest, string> sessionId,
                                                params Permission[]    permissions)
    => new(RuleKind.Session,
           permissions,
           request => RequestTargets.OfSession(sessionId((TRequest)request)));

  private static MethodRule OnRequest<TRequest>(Func<TRequest, RequestTargets> extract,
                                                params Permission[]            permissions)
    => new(RuleKind.Session,
           permissions,
           request => extract((TRequest)request));

  /// <summary>The result named by the first message of an upload, which must be its identifier</summary>
  private static RequestTargets UploadTargets(UploadResultDataRequest request)
    => request.TypeCase == UploadResultDataRequest.TypeOneofCase.Id
         ? RequestTargets.OfResults(request.Id.SessionId,
                                    [request.Id.ResultId])
         : throw new RpcException(new Status(StatusCode.InvalidArgument,
                                             "Message should be an Id"));

  private static MethodRule Listing(ListingTarget target,
                                    Permission    permission)
    => new(RuleKind.Listing,
           [permission],
           Listing: target);

  private static MethodRule Listing<TRequest>(ListingTarget                   target,
                                              Func<TRequest, RequestTargets?> listedTargets,
                                              Permission                      permission)
    => new(RuleKind.Listing,
           [permission],
           Listing: target,
           ListedTargets: request => listedTargets((TRequest)request));

  /// <summary>Sessions or tasks a task filter confines a listing to, null when a branch names neither</summary>
  private static RequestTargets? ListedTargets(Filters? filters)
    => ListedTargets(filters?.Or.Select(branch => branch.And.Where(field => field.Field?.FieldCase      == TaskField.FieldOneofCase.TaskSummaryField        &&
                                                                            field.ValueConditionCase    == FilterField.ValueConditionOneofCase.FilterString &&
                                                                            field.FilterString.Operator == FilterStringOperator.Equal)
                                                        .Select(field => field.Field.TaskSummaryField.Field switch
                                                                         {
                                                                           TaskSummaryEnumField.SessionId => (Named.Session, field.FilterString.Value),
                                                                           TaskSummaryEnumField.TaskId    => (Named.Item, field.FilterString.Value),
                                                                           _                              => (Named.Nothing, field.FilterString.Value),
                                                                         })),
                     true);

  /// <summary>Sessions or results a result filter confines a listing to, null when a branch names neither</summary>
  private static RequestTargets? ListedTargets(Api.gRPC.V1.Results.Filters? filters)
    => ListedTargets(filters?.Or.Select(branch => branch.And.Where(field => field.Field?.FieldCase == ResultField.FieldOneofCase.ResultRawField &&
                                                                            field.ValueConditionCase == Api.gRPC.V1.Results.FilterField.ValueConditionOneofCase
                                                                                                           .FilterString && field.FilterString.Operator ==
                                                                            FilterStringOperator.Equal)
                                                        .Select(field => field.Field.ResultRawField.Field switch
                                                                         {
                                                                           ResultRawEnumField.SessionId => (Named.Session, field.FilterString.Value),
                                                                           ResultRawEnumField.ResultId  => (Named.Item, field.FilterString.Value),
                                                                           _                            => (Named.Nothing, field.FilterString.Value),
                                                                         })),
                     false);

  /// <summary>
  ///   What a filter confines a listing to: a filter is an OR of branches, each an AND of conditions, so it is confined
  ///   when every branch requires its session, or the task or result listed, to equal a value
  /// </summary>
  /// <remarks>
  ///   Every row the filter matches is in one of the sessions named, or is one of the tasks or results named, so deciding
  ///   on their sessions decides the whole listing. A branch requiring several values matches only what meets all of
  ///   them: keeping one still covers it, the session preferably, which needs no lookup.
  /// </remarks>
  /// <param name="branches">For each branch, the conditions requiring a field to equal a value</param>
  /// <param name="tasks">Whether the items listed are tasks, rather than results</param>
  /// <returns>What the listing names, null when a branch names nothing or when there is no branch</returns>
  private static RequestTargets? ListedTargets(IEnumerable<IEnumerable<(Named Field, string Value)>>? branches,
                                               bool                                                   tasks)
  {
    var sessions = new HashSet<string>(StringComparer.Ordinal);
    var items    = new HashSet<string>(StringComparer.Ordinal);
    var any      = false;
    foreach (var branch in branches ?? [])
    {
      var conditions = branch.ToList();
      if (conditions.FirstOrDefault(condition => condition.Field == Named.Session) is (Named.Session, var session))
      {
        sessions.Add(session);
      }
      else if (conditions.FirstOrDefault(condition => condition.Field == Named.Item) is (Named.Item, var item))
      {
        items.Add(item);
      }
      else
      {
        return null;
      }

      any = true;
    }

    if (!any)
    {
      return null;
    }

    return RequestTargets.OfListing(sessions,
                                    tasks
                                      ? items
                                      : [],
                                    tasks
                                      ? []
                                      : items);
  }

  /// <summary>What a condition of a filter requires to equal a value</summary>
  private enum Named
  {
    /// <summary>Neither the session nor the listed item</summary>
    Nothing,

    /// <summary>The session</summary>
    Session,

    /// <summary>The task or result listed</summary>
    Item,
  }
}
