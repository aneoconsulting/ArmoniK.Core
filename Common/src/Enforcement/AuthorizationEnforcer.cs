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
    var (declared, taskOptions) = rule.Creation!(request);
    var partitions = SessionLifeCycleHelper.EffectivePartitions(declared,
                                                                options_.DefaultPartition);

    var creation = engine.DecideSessionCreation(caller.Caller,
                                                partitions);

    // Only the declared partitions are decided on: the default task options must use one of them, or the session would
    // run tasks in a partition its creation was not decided on. Checked once the creation is allowed, so that a caller
    // refused learns nothing of the partitions, the default one included
    var optionsPartition = SessionLifeCycleHelper.TaskOptionsPartition(taskOptions,
                                                                       options_.DefaultPartition);
    if (creation.Decision.IsAllowed && !partitions.Contains(optionsPartition))
    {
      Invalid(service,
              method,
              caller,
              rule,
              partitions,
              "partition of the default task options not declared");
      throw new RpcException(new Status(StatusCode.InvalidArgument,
                                        $"The partition {optionsPartition} of the default task options is not one of the partitions of the session: " +
                                        $"[{string.Join(", ", partitions)}]"));
    }

    Enforce(service,
            method,
            caller,
            rule,
            partitions,
            creation.Decision,
            () => new PartitionNotFoundException("One of the partitions does not exist"),
            engine.Generation);

    AuthorizationState.SetAuthorship(context,
                                     new SessionAuthorship(caller.Caller.Identity.Value,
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
  ///   allowed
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
    var cancellationToken = context.CancellationToken;

    // A request naming nothing acts on nothing and reveals nothing, as an empty list of tasks to cancel: allowed,
    // answered by the handler as without authorization. Ids that are all empty still name something, refused below.
    if (targets.SessionId is null && targets.ListedSessionIds.Count == 0 && targets.TaskIds.Count == 0 && targets.ResultIds.Count == 0)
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

    async Task<List<SessionData>> ReadSessionsAsync(IReadOnlyCollection<string> ids)
      => await sessionTable_.FindSessionsAsync(session => ids.Contains(session.SessionId),
                                               session => session,
                                               cancellationToken)
                            .ToListAsync(cancellationToken)
                            .ConfigureAwait(false);

    async Task<List<(string TaskId, string SessionId)>> LookUpTasksAsync(HashSet<string> ids)
      => await taskTable_.FindTasksAsync(task => ids.Contains(task.TaskId),
                                         task => new
                                                 {
                                                   task.TaskId,
                                                   task.SessionId,
                                                 },
                                         cancellationToken)
                         .Select(task => (task.TaskId, task.SessionId))
                         .ToListAsync(cancellationToken)
                         .ConfigureAwait(false);

    // Whole rows only for the handlers reading them, so that they do not read them again
    async Task<(List<(string ResultId, string SessionId)> Found, List<Result>? Rows)> LookUpResultsAsync(HashSet<string> ids)
    {
      Expression<Func<Result, bool>> namedResults = result => ids.Contains(result.ResultId);
      if (rule.KeepsResults)
      {
        var rows = await resultTable_.GetResults(namedResults,
                                                 result => result,
                                                 cancellationToken)
                                     .ToListAsync(cancellationToken)
                                     .ConfigureAwait(false);
        return (rows.Select(result => (result.ResultId, result.SessionId))
                    .ToList(), rows);
      }

      return (await resultTable_.GetResults(namedResults,
                                            result => new
                                                      {
                                                        result.ResultId,
                                                        result.SessionId,
                                                      },
                                            cancellationToken)
                                .Select(result => (result.ResultId, result.SessionId))
                                .ToListAsync(cancellationToken)
                                .ConfigureAwait(false), null);
    }

    var namedSessionIds = targets.ListedSessionIds.ToHashSet(StringComparer.Ordinal);
    if (targets.SessionId is not null)
    {
      namedSessionIds.Add(targets.SessionId);
    }

    var taskIds = targets.TaskIds.ToHashSet(StringComparer.Ordinal);
    // Empty result ids are left out; a request naming nothing else is refused below as absent, deciding on no session
    // would allow it
    var resultIds = targets.ResultIds.Where(id => !string.IsNullOrEmpty(id))
                           .ToHashSet(StringComparer.Ordinal);

    // The sessions named are read while the tasks and results are looked up
    var namedRead = namedSessionIds.Count == 0
                      ? Task.FromResult(new List<SessionData>())
                      : ReadSessionsAsync(namedSessionIds);
    var taskLookup = taskIds.Count == 0
                       ? Task.FromResult(new List<(string TaskId, string SessionId)>())
                       : LookUpTasksAsync(taskIds);
    var resultLookup = resultIds.Count == 0
                         ? Task.FromResult((new List<(string ResultId, string SessionId)>(), (List<Result>?)null))
                         : LookUpResultsAsync(resultIds);
    await Task.WhenAll(namedRead,
                       taskLookup,
                       resultLookup)
              .ConfigureAwait(false);

    var tasks = await taskLookup.ConfigureAwait(false);
    var (results, resultRows) = await resultLookup.ConfigureAwait(false);
    var sessions = (await namedRead.ConfigureAwait(false)).ToDictionary(session => session.SessionId,
                                                                        StringComparer.Ordinal);
    var otherSessionIds = tasks.Select(task => task.SessionId)
                               .Concat(results.Select(result => result.SessionId))
                               .Where(id => !sessions.ContainsKey(id))
                               .ToHashSet(StringComparer.Ordinal);
    if (otherSessionIds.Count != 0)
    {
      foreach (var session in await ReadSessionsAsync(otherSessionIds)
                                .ConfigureAwait(false))
      {
        sessions[session.SessionId] = session;
      }
    }

    AuthorizationState.SetResolvedSessions(context,
                                           sessions.Values);

    var decisions = sessions.Values.ToDictionary(session => session.SessionId,
                                                 session =>
                                                 {
                                                   var facts = SessionDataFields.Facts(session);
                                                   return rule.Permissions.Select(permission => engine.DecideOnSession(caller.Caller,
                                                                                                                       permission,
                                                                                                                       facts))
                                                              .ToList();
                                                 },
                                                 StringComparer.Ordinal);

    // The refusal on the sessions given, null when they all allow: a session absent or that the caller cannot see comes
    // before one the caller sees without the permission
    (DecisionOutcome Outcome, string Reason)? RefusalOn(IEnumerable<string> sessionIds)
    {
      (DecisionOutcome Outcome, string Reason)? forbidden = null;
      foreach (var sessionId in sessionIds)
      {
        if (!decisions.TryGetValue(sessionId,
                                   out var sessionDecisions))
        {
          return (DecisionOutcome.NotFound, "session not found");
        }

        foreach (var decision in sessionDecisions)
        {
          if (decision.Outcome == DecisionOutcome.NotFound)
          {
            return (decision.Outcome, decision.Reason.ToString());
          }

          if (decision.Outcome == DecisionOutcome.Forbidden)
          {
            forbidden ??= (decision.Outcome, decision.Reason.ToString());
          }
        }
      }

      return forbidden;
    }

    // Decided in this order: the sessions named, then the tasks, then the results. What the caller cannot see is
    // answered as absent, as what does not exist, and what it sees without the permission as forbidden
    void Decide(IReadOnlyCollection<string> audited,
                string?                     absent,
                IEnumerable<string>         sessionIds,
                Func<Exception>             notFound)
    {
      if ((absent is null
             ? RefusalOn(sessionIds)
             : (DecisionOutcome.NotFound, absent)) is not
          {
          } refusal)
      {
        return;
      }

      Refuse(service,
             method,
             caller,
             rule,
             audited,
             refusal.Reason,
             refusal.Outcome);
      throw refusal.Outcome == DecisionOutcome.NotFound
              ? notFound()
              : new RpcException(new Status(StatusCode.PermissionDenied,
                                            "Not authorized"));
    }

    Decide(namedSessionIds,
           null,
           namedSessionIds,
           () => new SessionNotFoundException("Session not found"));

    // Tasks and results named next to a session must belong to it; those of a listing are not confined by the sessions
    // it names
    if (targets.TaskIds.Count != 0)
    {
      Decide(taskIds,
             tasks.Count != taskIds.Count
               ? "task not found"
               : targets.SessionId is not null && tasks.Any(task => task.SessionId != targets.SessionId)
                 ? "task of another session"
                 : null,
             tasks.Select(task => task.SessionId),
             () => new TaskNotFoundException("Task not found"));
    }

    if (targets.ResultIds.Count != 0)
    {
      Decide(targets.ResultIds,
             results.Count != resultIds.Count || sessions.Count == 0
               ? "result not found"
               : targets.SessionId is not null && results.Any(result => result.SessionId != targets.SessionId)
                 ? "result of another session"
                 : null,
             results.Select(result => result.SessionId),
             () => new ResultNotFoundException("Result not found"));
      if (resultRows is not null)
      {
        AuthorizationState.SetResolvedResults(context,
                                              resultRows);
      }
    }

    var decidedSessionIds = sessions.Keys.ToList();
    Allow(service,
          method,
          caller,
          rule,
          decidedSessionIds,
          decisions.Values.SelectMany(sessionDecisions => sessionDecisions)
                   .SelectMany(decision => decision.AllowingGrants)
                   .DistinctBy(grant => grant.Id),
          engine.Generation);
    return decidedSessionIds;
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
}
