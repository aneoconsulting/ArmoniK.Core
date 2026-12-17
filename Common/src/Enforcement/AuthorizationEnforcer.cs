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
using System.Linq.Expressions;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Authorization;
using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.Injection.Options;
using ArmoniK.Core.Common.Storage;

using Grpc.Core;

using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace ArmoniK.Core.Common.Enforcement;

/// <summary>
///   Decides requests and refuses those that are not allowed
/// </summary>
public class AuthorizationEnforcer
{
  // Ids given in the message refusing a request, the others being counted
  private const int MaxIdsDescribed = 10;

  /// <summary>
  ///   Key of <see cref="HttpContext.Items" /> where the caller authenticated by <see cref="AuthenticateAsync" /> is kept
  ///   for
  ///   <see cref="AuthorizeAsync" />
  /// </summary>
  public static readonly object CallerKey = new();

  private readonly AuthorizationAudit             audit_;
  private readonly CallerResolver                 callerResolver_;
  private readonly IDecisionEngineProvider        engineProvider_;
  private readonly ILogger<AuthorizationEnforcer> logger_;
  private readonly Submitter                      options_;
  private readonly IResultTable                   resultTable_;
  private readonly ISessionTable                  sessionTable_;
  private readonly ITaskTable                     taskTable_;

  /// <summary>
  ///   Build the enforcer
  /// </summary>
  public AuthorizationEnforcer(IDecisionEngineProvider        engineProvider,
                               CallerResolver                 callerResolver,
                               AuthorizationAudit             audit,
                               ISessionTable                  sessionTable,
                               ITaskTable                     taskTable,
                               IResultTable                   resultTable,
                               Submitter                      options,
                               ILogger<AuthorizationEnforcer> logger)
  {
    engineProvider_ = engineProvider;
    callerResolver_ = callerResolver;
    audit_          = audit;
    sessionTable_   = sessionTable;
    taskTable_      = taskTable;
    resultTable_    = resultTable;
    options_        = options;
    logger_         = logger;
  }

  /// <summary>
  ///   Authenticate the caller of a request from the headers of the request only
  /// </summary>
  /// <param name="service">Name of the service class</param>
  /// <param name="method">Name of the method</param>
  /// <param name="rule">Rule of the method</param>
  /// <param name="http">HTTP context of the request</param>
  /// <returns>The caller</returns>
  /// <exception cref="RpcException">
  ///   <see cref="StatusCode.Unauthenticated" /> without credential or with an invalid one,
  ///   <see cref="StatusCode.Unavailable" /> when the credential could not be checked
  /// </exception>
  public async Task<AuthenticatedCaller> AuthenticateAsync(string      service,
                                                           string      method,
                                                           MethodRule  rule,
                                                           HttpContext http)
  {
    AuthenticatedCaller? caller;

    try
    {
      caller = await callerResolver_.ResolveAsync(http)
                                    .ConfigureAwait(false);
    }
    catch (FormatException e)
    {
      audit_.Record(service,
                    method,
                    null,
                    "Unauthenticated",
                    rule.Permissions,
                    [],
                    [],
                    e.Message);
      throw new RpcException(new Status(StatusCode.Unauthenticated,
                                        e.Message));
    }
    catch (Exception e) when (e is not OperationCanceledException)
    {
      // The credential could not be checked, which says nothing of it: answered as unavailable, so that callers retry
      logger_.LogWarning(e,
                         "Authentication of {Service}.{Method} faulted",
                         service,
                         method);
      audit_.Record(service,
                    method,
                    null,
                    "Fault",
                    rule.Permissions,
                    [],
                    [],
                    e.Message);
      throw new RpcException(new Status(StatusCode.Unavailable,
                                        "The credential could not be checked"));
    }

    if (caller is null)
    {
      audit_.Record(service,
                    method,
                    null,
                    "Unauthenticated",
                    rule.Permissions,
                    [],
                    [],
                    "no credential");
      throw new RpcException(new Status(StatusCode.Unauthenticated,
                                        callerResolver_.MissingCredential));
    }

    return caller;
  }

  /// <summary>
  ///   Decide a request, throwing when it is not allowed
  /// </summary>
  /// <param name="service">Name of the service class</param>
  /// <param name="method">Name of the method</param>
  /// <param name="rule">Rule of the method</param>
  /// <param name="request">
  ///   The request, or the first message of a request stream; null for a stream whose rule does not read it
  /// </param>
  /// <param name="context">Context of the call, where the decision leaves what handlers need</param>
  /// <exception cref="RpcException">The request is not allowed</exception>
  /// <exception cref="ArgumentNullException">The rule reads the request and none was given</exception>
  public async Task AuthorizeAsync(string            service,
                                   string            method,
                                   MethodRule        rule,
                                   object?           request,
                                   ServerCallContext context)
  {
    // So that the kinds below reading the request can take it as present
    if (rule.ReadsRequest && request is null)
    {
      throw new ArgumentNullException(nameof(request),
                                      $"The rule of {service}.{method} reads the request");
    }

    var caller = Authenticated(service,
                               method,
                               context);

    try
    {
      var engine = await engineProvider_.GetEngineAsync(context.CancellationToken)
                                        .ConfigureAwait(false);
      AuthorizationState.Set(context,
                             caller,
                             engine);

      switch (rule.Kind)
      {
        // NoAuthorization is served before the enforcer; were it to reach it, the method still needs no permission
        case RuleKind.NoAuthorization:
        case RuleKind.Credential:
          Allow(service,
                method,
                caller,
                rule,
                [],
                [],
                engine.Generation);
          return;
        case RuleKind.SessionCreation:
          DecideSessionCreation(service,
                                method,
                                caller,
                                rule,
                                engine,
                                request!,
                                context);
          return;
        case RuleKind.Partition:
        {
          var partition = Extract(service,
                                  method,
                                  caller,
                                  rule,
                                  request!)
                            .Partition ?? "";
          Enforce(service,
                  method,
                  caller,
                  rule,
                  [partition],
                  engine.DecidePartitionRead(caller.Caller,
                                             partition),
                  () => new PartitionNotFoundException($"Partition {partition} was not found"),
                  engine.Generation);
          return;
        }
        case RuleKind.Listing:
          await PrepareListingAsync(service,
                                    method,
                                    caller,
                                    rule,
                                    engine,
                                    request,
                                    context)
            .ConfigureAwait(false);
          return;
        case RuleKind.Session:
          await DecideOnSessionsAsync(service,
                                      method,
                                      caller,
                                      rule,
                                      engine,
                                      Extract(service,
                                              method,
                                              caller,
                                              rule,
                                              request!),
                                      context)
            .ConfigureAwait(false);
          return;
        case RuleKind.Unsupported:
        default:
          audit_.Record(service,
                        method,
                        caller,
                        nameof(DecisionOutcome.Forbidden),
                        rule.Permissions,
                        [],
                        [],
                        "method not supported while authorization is enabled");
          throw new RpcException(new Status(StatusCode.PermissionDenied,
                                            rule.Instead is null
                                              ? "This method is not supported while authorization is enabled"
                                              : $"This method is not supported while authorization is enabled: {rule.Instead}"));
      }
    }
    catch (Exception e) when (e is not (RpcException or OperationCanceledException) && !IsRefusal(e))
    {
      audit_.Record(service,
                    method,
                    caller,
                    "Fault",
                    rule.Permissions,
                    [],
                    [],
                    e.Message);

      if (e is GrantsUnavailableException)
      {
        // Answered as unavailable by the exception interceptor, the failed read being counted where it happened
        throw;
      }

      // A fault says nothing of the session: it is answered as unavailable, so that callers retry, without counting
      // toward the errors that stop the control plane, since the request itself may cause it
      logger_.LogWarning(e,
                         "Authorization of {Service}.{Method} faulted",
                         service,
                         method);
      throw new AuthorizationUnavailableException("Authorization could not be decided",
                                                  e);
    }
  }

  /// <summary>
  ///   Refuse a request stream without any message, which names nothing to decide on
  /// </summary>
  /// <param name="service">Name of the service class</param>
  /// <param name="method">Name of the method</param>
  /// <param name="rule">Rule of the method</param>
  /// <param name="context">Context of the call</param>
  /// <returns>The refusal to throw</returns>
  public RpcException RefuseEmptyStream(string            service,
                                        string            method,
                                        MethodRule        rule,
                                        ServerCallContext context)
  {
    Invalid(service,
            method,
            Authenticated(service,
                          method,
                          context),
            rule,
            [],
            "empty request stream");
    return new RpcException(new Status(StatusCode.InvalidArgument,
                                       "The request stream is empty"));
  }

  /// <summary>
  ///   The caller, authenticated before the request was read by the authentication middleware: without it, the request
  ///   of a caller without valid credentials would have been read, so the request is not decided
  /// </summary>
  private static AuthenticatedCaller Authenticated(string            service,
                                                   string            method,
                                                   ServerCallContext context)
    => context.GetHttpContext()
              .Items.TryGetValue(CallerKey,
                                 out var authenticated) && authenticated is AuthenticatedCaller caller
         ? caller
         : throw new InvalidOperationException($"{service}.{method} reached authorization without being authenticated: " +
                                               $"{nameof(CallerAuthenticationMiddlewareExt.UseCallerAuthentication)} must run after routing");

  /// <summary>
  ///   What the request names, a request too malformed to name it being refused as invalid and recorded as such
  /// </summary>
  private RequestTargets Extract(string              service,
                                 string              method,
                                 AuthenticatedCaller caller,
                                 MethodRule          rule,
                                 object              request)
  {
    try
    {
      return rule.Extract!(request);
    }
    catch (RpcException e) when (e.StatusCode == StatusCode.InvalidArgument)
    {
      Invalid(service,
              method,
              caller,
              rule,
              [],
              e.Status.Detail);
      throw;
    }
  }

  private static bool IsRefusal(Exception e)
    => e is SessionNotFoundException or TaskNotFoundException or ResultNotFoundException or PartitionNotFoundException;

  private void DecideSessionCreation(string              service,
                                     string              method,
                                     AuthenticatedCaller caller,
                                     MethodRule          rule,
                                     DecisionEngine      engine,
                                     object              request,
                                     ServerCallContext   context)
  {
    var declared = rule.Creation!(request);
    var partitions = SessionLifeCycleHelper.EffectivePartitions(declared,
                                                                options_.DefaultPartition);

    var creation = engine.DecideSessionCreation(caller.Caller,
                                                partitions);

    Enforce(service,
            method,
            caller,
            rule,
            partitions,
            creation.Decision,
            () => new PartitionNotFoundException("One of the partitions does not exist"),
            engine.Generation);

    AuthorizationState.SetAuthorship(context,
                                     new SessionAuthorship(caller.Caller.Identity,
                                                           creation.CreatedUnder));
  }

  private async Task PrepareListingAsync(string              service,
                                         string              method,
                                         AuthenticatedCaller caller,
                                         MethodRule          rule,
                                         DecisionEngine      engine,
                                         object?             request,
                                         ServerCallContext   context)
  {
    var permission = rule.Permissions.Single();

    LambdaExpression filter;
    if (rule.Listing == ListingTarget.Partitions)
    {
      var partitions = engine.ReadablePartitions(caller.Caller);
      var ids        = partitions.Partitions.ToList();
      filter = partitions.Unrestricted
                 ? _ => true
                 : (Expression<Func<PartitionData, bool>>)(partition => ids.Contains(partition.PartitionId));
    }
    else if (engine.HoldsUnconditionally(caller.Caller,
                                         permission))
    {
      // Held across the cluster: nothing to decide on
      filter = rule.Listing switch
               {
                 ListingTarget.Sessions                            => (Expression<Func<SessionData, bool>>)(_ => true),
                 ListingTarget.Results                             => (Expression<Func<Result, bool>>)(_ => true),
                 ListingTarget.Tasks or ListingTarget.Applications => (Expression<Func<TaskData, bool>>)(_ => true),
                 _ => throw new ArgumentOutOfRangeException(nameof(rule),
                                                            rule.Listing,
                                                            "Unknown listing target"),
               };
    }
    else if (rule.Listing == ListingTarget.Sessions)
    {
      // Sessions carry the fields conditions test: the condition is a filter of the listing
      filter = engine.SessionPredicate(caller.Caller,
                                       permission,
                                       SessionDataFields.Fields);
    }
    else
    {
      // Tasks and results do not carry the fields of their session: a listing is decided on the sessions its filter
      // names, as a request naming them, so that its cost follows what it names rather than what the caller may see
      if (rule.ListedTargets?.Invoke(request!) is not
          {
          } targets)
      {
        Refuse(service,
               method,
               caller,
               rule,
               [],
               "listing confined to no session",
               DecisionOutcome.Forbidden);
        throw new RpcException(new Status(StatusCode.PermissionDenied,
                                          rule.Listing == ListingTarget.Applications
                                            ? $"Listing applications requires {permission} across the cluster"
                                            : $"Without {permission} across the cluster, every branch of the filter must require the session, or the {(rule.Listing == ListingTarget.Tasks ? "task" : "result")} id, to equal a value"));
      }

      var sessionIds = (await DecideOnSessionsAsync(service,
                                                    method,
                                                    caller,
                                                    rule,
                                                    engine,
                                                    targets,
                                                    context)
                          .ConfigureAwait(false)).ToList();

      // The listing is restricted to the sessions decided on as well, whatever the handler makes of the filter
      AuthorizationState.SetListingFilter(context,
                                          rule.Listing == ListingTarget.Results
                                            ? (Expression<Func<Result, bool>>)(result => sessionIds.Contains(result.SessionId))
                                            : (Expression<Func<TaskData, bool>>)(task => sessionIds.Contains(task.SessionId)));
      return;
    }

    Allow(service,
          method,
          caller,
          rule,
          [],
          [],
          engine.Generation);
    AuthorizationState.SetListingFilter(context,
                                        filter);
  }

  /// <summary>
  ///   Decide a request on the sessions it names, or those of the tasks and results it names, throwing when it is not
  ///   allowed: the sessions named are checked first, then the tasks, then the results. What the caller cannot see is
  ///   answered as absent, as what does not exist, and what it sees without the permission as forbidden.
  /// </summary>
  /// <returns>The sessions decided on, none for a request naming nothing</returns>
  private async Task<IReadOnlyCollection<string>> DecideOnSessionsAsync(string              service,
                                                                        string              method,
                                                                        AuthenticatedCaller caller,
                                                                        MethodRule          rule,
                                                                        DecisionEngine      engine,
                                                                        RequestTargets      targets,
                                                                        ServerCallContext   context)
  {
    // A request naming nothing acts on nothing and reveals nothing, as an empty list of tasks to cancel: allowed,
    // answered by the handler as without authorization. An empty id still names something, refused as absent.
    if (targets.NamesNothing)
    {
      Allow(service,
            method,
            caller,
            rule,
            [],
            [],
            engine.Generation);
      return [];
    }

    var resolved = await ResolveAsync(targets,
                                      rule.KeepsResults,
                                      context.CancellationToken)
                     .ConfigureAwait(false);

    var decisions = new Dictionary<string, Decision>(StringComparer.Ordinal);
    foreach (var session in resolved.Sessions.Values)
    {
      var facts = SessionDataFields.Facts(session,
                                          logger_);
      var perPermission = rule.Permissions.Select(permission => engine.DecideOnSession(caller.Caller,
                                                                                       permission,
                                                                                       facts))
                              .ToList();
      // Not found comes before forbidden, so that a session the caller cannot see is not revealed by another permission
      decisions[session.SessionId] = perPermission.FirstOrDefault(decision => decision.Outcome == DecisionOutcome.NotFound) ??
                                     perPermission.FirstOrDefault(decision => !decision.IsAllowed) ??
                                     Decision.Allow(perPermission.SelectMany(decision => decision.AllowingGrants)
                                                                 .ToList());
    }

    var request = new AuditedRequest(service,
                                     method,
                                     caller,
                                     rule,
                                     engine.Generation);
    // Tasks and results named next to a declared session must belong to it; those of a listing, which declares none,
    // are not confined by the sessions it names
    Check(request,
          "session",
          targets.SessionIds,
          resolved.Sessions.Keys.ToDictionary(id => id,
                                              id => id,
                                              StringComparer.Ordinal),
          null,
          decisions,
          ids => new SessionNotFoundException($"Sessions not found: {ids}"));
    Check(request,
          "task",
          targets.TaskIds,
          resolved.TaskSessions,
          targets.SessionId,
          decisions,
          ids => new TaskNotFoundException($"Tasks not found: {ids}"));
    Check(request,
          "result",
          targets.ResultIds,
          resolved.ResultSessions,
          targets.SessionId,
          decisions,
          ids => new ResultNotFoundException($"Results not found: {ids}"));

    // Kept for the handlers, which only run once the request is allowed, so that they do not read them again
    AuthorizationState.SetResolvedSessions(context,
                                           resolved.Sessions.Values);
    if (resolved.ResultRows is not null)
    {
      AuthorizationState.SetResolvedResults(context,
                                            resolved.ResultRows);
    }

    var decidedSessionIds = resolved.Sessions.Keys.ToList();
    Allow(service,
          method,
          caller,
          rule,
          decidedSessionIds,
          decisions.Values.SelectMany(decision => decision.AllowingGrants)
                   .DistinctBy(grant => grant.Id),
          engine.Generation);
    return decidedSessionIds;
  }

  /// <summary>
  ///   Check the ids of one kind named by a request, auditing and throwing when one is refused: absent before forbidden
  /// </summary>
  /// <param name="request">The request audited</param>
  /// <param name="kind">What the ids are, as named in the audit and the messages</param>
  /// <param name="ids">The ids named</param>
  /// <param name="sessionOf">The session of each id found</param>
  /// <param name="declaredSessionId">The session the ids must belong to, null when they are not confined to one</param>
  /// <param name="decisions">The decision on each session read</param>
  /// <param name="notFound">The exception answering the absent ids, given their description</param>
  private void Check(AuditedRequest                        request,
                     string                                kind,
                     IReadOnlyCollection<string>           ids,
                     IReadOnlyDictionary<string, string>   sessionOf,
                     string?                               declaredSessionId,
                     IReadOnlyDictionary<string, Decision> decisions,
                     Func<string, Exception>               notFound)
  {
    var refused = ids.Select(id => (Id: id, Verdict: Verdict(id)))
                     .Where(refusal => refusal.Verdict.Outcome != DecisionOutcome.Allow)
                     .ToList();
    if (refused.Count == 0)
    {
      return;
    }

    var absent = refused.Where(refusal => refusal.Verdict.Outcome == DecisionOutcome.NotFound)
                        .ToList();
    var shown = absent.Count != 0
                  ? absent
                  : refused;
    // An id named twice is given once
    var shownIds = shown.Select(refusal => refusal.Id)
                        .Distinct(StringComparer.Ordinal)
                        .ToList();
    Refuse(request.Service,
           request.Method,
           request.Caller,
           request.Rule,
           shownIds,
           shown[0].Verdict.Reason,
           shown[0].Verdict.Outcome,
           request.Generation);

    var described = Describe(shownIds);
    throw absent.Count != 0
            ? notFound(described)
            : new RpcException(new Status(StatusCode.PermissionDenied,
                                          $"Not authorized on {kind}s: {described}"));

    (DecisionOutcome Outcome, string Reason) Verdict(string id)
    {
      if (!sessionOf.TryGetValue(id,
                                 out var sessionId))
      {
        return (DecisionOutcome.NotFound, $"{kind} not found");
      }

      if (declaredSessionId is not null && sessionId != declaredSessionId)
      {
        return (DecisionOutcome.NotFound, $"{kind} of another session");
      }

      if (!decisions.TryGetValue(sessionId,
                                 out var decision))
      {
        return (DecisionOutcome.NotFound, "session not found");
      }

      return (decision.Outcome, decision.Reason.ToString());
    }
  }

  // The first ids, enough to find them without making the message as long as the request
  private static string Describe(IReadOnlyList<string> ids)
    => ids.Count <= MaxIdsDescribed
         ? string.Join(", ",
                       ids)
         : $"{string.Join(", ", ids.Take(MaxIdsDescribed))} and {ids.Count - MaxIdsDescribed} more";

  /// <summary>
  ///   Read what the storage holds about the ids named: the sessions named are read while the tasks and results are
  ///   looked up, then the sessions of the tasks and results found
  /// </summary>
  /// <param name="targets">What the request names</param>
  /// <param name="keepResults">Whether the results are read whole, for the handlers that use them</param>
  /// <param name="cancellationToken">Token used to cancel the reads</param>
  /// <returns>What the storage holds</returns>
  private async Task<ResolvedTargets> ResolveAsync(RequestTargets    targets,
                                                   bool              keepResults,
                                                   CancellationToken cancellationToken)
  {
    var namedSessions = ReadSessionsAsync(targets.SessionIds,
                                          cancellationToken);
    var tasks = LookUpTasksAsync(targets.TaskIds,
                                 cancellationToken);
    var results = LookUpResultsAsync(targets.ResultIds,
                                     keepResults,
                                     cancellationToken);
    await Task.WhenAll(namedSessions,
                       tasks,
                       results)
              .ConfigureAwait(false);

    var sessions = (await namedSessions.ConfigureAwait(false)).ToDictionary(session => session.SessionId,
                                                                            StringComparer.Ordinal);
    var taskSessions = await tasks.ConfigureAwait(false);
    var (resultSessions, resultRows) = await results.ConfigureAwait(false);

    var otherSessionIds = taskSessions.Values.Concat(resultSessions.Values)
                                      .Where(id => !sessions.ContainsKey(id))
                                      .ToHashSet(StringComparer.Ordinal);
    foreach (var session in await ReadSessionsAsync(otherSessionIds,
                                                    cancellationToken)
                              .ConfigureAwait(false))
    {
      sessions[session.SessionId] = session;
    }

    return new ResolvedTargets(sessions,
                               taskSessions,
                               resultSessions,
                               resultRows);
  }

  private async Task<IReadOnlyList<SessionData>> ReadSessionsAsync(IReadOnlyCollection<string> ids,
                                                                   CancellationToken           cancellationToken)
    => ids.Count == 0
         ? []
         : await sessionTable_.FindSessionsAsync(session => ids.Contains(session.SessionId),
                                                 session => session,
                                                 cancellationToken)
                              .ToListAsync(cancellationToken)
                              .ConfigureAwait(false);

  // The session of each task found, by task id
  private async Task<IReadOnlyDictionary<string, string>> LookUpTasksAsync(IReadOnlyCollection<string> ids,
                                                                           CancellationToken           cancellationToken)
    => ids.Count == 0
         ? new Dictionary<string, string>()
         : await taskTable_.FindTasksAsync(task => ids.Contains(task.TaskId),
                                           task => new
                                                   {
                                                     task.TaskId,
                                                     task.SessionId,
                                                   },
                                           cancellationToken)
                           .ToDictionaryAsync(task => task.TaskId,
                                              task => task.SessionId,
                                              StringComparer.Ordinal,
                                              cancellationToken)
                           .ConfigureAwait(false);

  // The session of each result found, by result id, and the results whole when they are kept
  private async Task<(IReadOnlyDictionary<string, string> Sessions, IReadOnlyList<Result>? Rows)> LookUpResultsAsync(IReadOnlyCollection<string> ids,
                                                                                                                     bool                        keepResults,
                                                                                                                     CancellationToken           cancellationToken)
  {
    if (ids.Count == 0)
    {
      return (new Dictionary<string, string>(), null);
    }

    Expression<Func<Result, bool>> named = result => ids.Contains(result.ResultId);
    if (keepResults)
    {
      var rows = await resultTable_.GetResults(named,
                                               result => result,
                                               cancellationToken)
                                   .ToListAsync(cancellationToken)
                                   .ConfigureAwait(false);
      return (rows.ToDictionary(result => result.ResultId,
                                result => result.SessionId,
                                StringComparer.Ordinal), rows);
    }

    return (await resultTable_.GetResults(named,
                                          result => new
                                                    {
                                                      result.ResultId,
                                                      result.SessionId,
                                                    },
                                          cancellationToken)
                              .ToDictionaryAsync(result => result.ResultId,
                                                 result => result.SessionId,
                                                 StringComparer.Ordinal,
                                                 cancellationToken)
                              .ConfigureAwait(false), null);
  }

  private void Enforce(string              service,
                       string              method,
                       AuthenticatedCaller caller,
                       MethodRule          rule,
                       IEnumerable<string> targets,
                       Decision            decision,
                       Func<Exception>     notFound,
                       long                generation)
  {
    if (decision.IsAllowed)
    {
      Allow(service,
            method,
            caller,
            rule,
            targets,
            decision.AllowingGrants,
            generation);
      return;
    }

    Refuse(service,
           method,
           caller,
           rule,
           targets,
           decision.Detail is null
             ? decision.Reason.ToString()
             : $"{decision.Reason} {decision.Detail}",
           decision.Outcome,
           generation);

    throw decision.Outcome == DecisionOutcome.NotFound
            ? notFound()
            : new RpcException(new Status(StatusCode.PermissionDenied,
                                          "Not authorized"));
  }

  private void Allow(string              service,
                     string              method,
                     AuthenticatedCaller caller,
                     MethodRule          rule,
                     IEnumerable<string> targets,
                     IEnumerable<Grant>  grants,
                     long                generation)
    => audit_.Record(service,
                     method,
                     caller,
                     nameof(DecisionOutcome.Allow),
                     rule.Permissions,
                     targets,
                     grants,
                     generation: generation);

  private void Invalid(string              service,
                       string              method,
                       AuthenticatedCaller caller,
                       MethodRule          rule,
                       IEnumerable<string> targets,
                       string              reason)
    => audit_.Record(service,
                     method,
                     caller,
                     "Invalid",
                     rule.Permissions,
                     targets,
                     [],
                     reason);

  private void Refuse(string              service,
                      string              method,
                      AuthenticatedCaller caller,
                      MethodRule          rule,
                      IEnumerable<string> targets,
                      string              reason,
                      DecisionOutcome     outcome    = DecisionOutcome.NotFound,
                      long?               generation = null)
    => audit_.Record(service,
                     method,
                     caller,
                     outcome.ToString(),
                     rule.Permissions,
                     targets,
                     [],
                     reason,
                     generation);

  /// <summary>
  ///   A request as audited
  /// </summary>
  private sealed record AuditedRequest(string              Service,
                                       string              Method,
                                       AuthenticatedCaller Caller,
                                       MethodRule          Rule,
                                       long                Generation);

  /// <summary>
  ///   What the storage holds about the ids a request names
  /// </summary>
  /// <param name="Sessions">The sessions found, named or holding a task or result found, by id</param>
  /// <param name="TaskSessions">The session of each task found, by task id</param>
  /// <param name="ResultSessions">The session of each result found, by result id</param>
  /// <param name="ResultRows">The results found, read whole for the handlers that use them; null otherwise</param>
  private sealed record ResolvedTargets(IReadOnlyDictionary<string, SessionData> Sessions,
                                        IReadOnlyDictionary<string, string>      TaskSessions,
                                        IReadOnlyDictionary<string, string>      ResultSessions,
                                        IReadOnlyList<Result>?                   ResultRows);
}
