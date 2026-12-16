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

using ArmoniK.Core.Authorization;
using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.Storage;

using Grpc.Core;

namespace ArmoniK.Core.Common.Enforcement;

/// <summary>
///   What a request names
/// </summary>
internal enum TargetKind
{
  /// <summary>A session</summary>
  Session,

  /// <summary>A task</summary>
  Task,

  /// <summary>A result</summary>
  Result,
}

/// <summary>
///   The ids a request names, without duplicates
/// </summary>
/// <param name="Sessions">The sessions named, the declared one included</param>
/// <param name="Tasks">The tasks named</param>
/// <param name="Results">The results named</param>
internal sealed record NamedIds(IReadOnlySet<string> Sessions,
                                IReadOnlySet<string> Tasks,
                                IReadOnlySet<string> Results)
{
  /// <summary>Whether the request names nothing</summary>
  public bool IsEmpty
    => Sessions.Count == 0 && Tasks.Count == 0 && Results.Count == 0;

  /// <summary>
  ///   The ids named by a request
  /// </summary>
  /// <param name="targets">What the request names</param>
  /// <returns>The ids, without duplicates</returns>
  public static NamedIds Of(RequestTargets targets)
  {
    var sessions = targets.ListedSessionIds.ToHashSet(StringComparer.Ordinal);
    if (targets.SessionId is not null)
    {
      sessions.Add(targets.SessionId);
    }

    return new NamedIds(sessions,
                        targets.TaskIds.ToHashSet(StringComparer.Ordinal),
                        targets.ResultIds.ToHashSet(StringComparer.Ordinal));
  }
}

/// <summary>
///   What the storage holds about the ids a request names
/// </summary>
/// <param name="Sessions">The sessions found, named or holding a task or result found, by id</param>
/// <param name="TaskSessions">The session of each task found, by task id</param>
/// <param name="ResultSessions">The session of each result found, by result id</param>
/// <param name="ResultRows">The results found, read whole for the handlers that use them; null otherwise</param>
internal sealed record ResolvedTargets(IReadOnlyDictionary<string, SessionData> Sessions,
                                       IReadOnlyDictionary<string, string>      TaskSessions,
                                       IReadOnlyDictionary<string, string>      ResultSessions,
                                       IReadOnlyList<Result>?                   ResultRows);

/// <summary>
///   Why a request is refused
/// </summary>
/// <param name="Kind">What the refusal is about</param>
/// <param name="Targets">The ids audited with the refusal</param>
/// <param name="Outcome">Not found or forbidden</param>
/// <param name="Reason">The reason audited</param>
internal sealed record Refusal(TargetKind                  Kind,
                               IReadOnlyCollection<string> Targets,
                               DecisionOutcome             Outcome,
                               string                      Reason)
{
  /// <summary>
  ///   A refusal of what is absent, or that the caller cannot see
  /// </summary>
  public static Refusal Absent(TargetKind                  kind,
                               IReadOnlyCollection<string> targets,
                               string                      reason)
    => new(kind,
           targets,
           DecisionOutcome.NotFound,
           reason);

  /// <summary>
  ///   The exception answering the refusal: absent as not found, by kind, and forbidden as denied
  /// </summary>
  /// <returns>The exception</returns>
  public Exception ToException()
    => Outcome != DecisionOutcome.NotFound
         ? new RpcException(new Status(StatusCode.PermissionDenied,
                                       "Not authorized"))
         : Kind switch
           {
             TargetKind.Session => new SessionNotFoundException("Session not found"),
             TargetKind.Task    => new TaskNotFoundException("Task not found"),
             _                  => new ResultNotFoundException("Result not found"),
           };
}

/// <summary>
///   Decides a request on what it names, once the sessions it reaches are read: the sessions named, then the tasks, then
///   the results. What the caller cannot see is answered as absent, as what does not exist, and what it sees without the
///   permission as forbidden
/// </summary>
internal static class TargetDecision
{
  /// <summary>
  ///   The first refusal of a request, null when it is allowed
  /// </summary>
  /// <param name="targets">What the request names</param>
  /// <param name="named">The ids it names</param>
  /// <param name="resolved">What the storage holds about them</param>
  /// <param name="decisions">The decisions on each session read, one per permission required</param>
  /// <returns>The refusal, null when allowed</returns>
  public static Refusal? FirstRefusal(RequestTargets                                       targets,
                                      NamedIds                                             named,
                                      ResolvedTargets                                      resolved,
                                      IReadOnlyDictionary<string, IReadOnlyList<Decision>> decisions)
    => OnSessions(named,
                  decisions) ?? OnTasks(targets,
                                        named,
                                        resolved,
                                        decisions) ?? OnResults(targets,
                                                                named,
                                                                resolved,
                                                                decisions);

  private static Refusal? OnSessions(NamedIds                                             named,
                                     IReadOnlyDictionary<string, IReadOnlyList<Decision>> decisions)
    => RefusalOn(TargetKind.Session,
                 named.Sessions,
                 named.Sessions,
                 decisions);

  private static Refusal? OnTasks(RequestTargets                                       targets,
                                  NamedIds                                             named,
                                  ResolvedTargets                                      resolved,
                                  IReadOnlyDictionary<string, IReadOnlyList<Decision>> decisions)
  {
    if (named.Tasks.Count == 0)
    {
      return null;
    }

    if (resolved.TaskSessions.Count != named.Tasks.Count)
    {
      return Refusal.Absent(TargetKind.Task,
                            named.Tasks,
                            "task not found");
    }

    if (OutsideDeclaredSession(targets,
                               resolved.TaskSessions.Values))
    {
      return Refusal.Absent(TargetKind.Task,
                            named.Tasks,
                            "task of another session");
    }

    return RefusalOn(TargetKind.Task,
                     named.Tasks,
                     resolved.TaskSessions.Values,
                     decisions);
  }

  private static Refusal? OnResults(RequestTargets                                       targets,
                                    NamedIds                                             named,
                                    ResolvedTargets                                      resolved,
                                    IReadOnlyDictionary<string, IReadOnlyList<Decision>> decisions)
  {
    if (named.Results.Count == 0)
    {
      return null;
    }

    if (resolved.ResultSessions.Count != named.Results.Count)
    {
      return Refusal.Absent(TargetKind.Result,
                            named.Results,
                            "result not found");
    }

    if (OutsideDeclaredSession(targets,
                               resolved.ResultSessions.Values))
    {
      return Refusal.Absent(TargetKind.Result,
                            named.Results,
                            "result of another session");
    }

    return RefusalOn(TargetKind.Result,
                     named.Results,
                     resolved.ResultSessions.Values,
                     decisions);
  }

  // Tasks and results named next to a declared session must belong to it; those of a listing, which declares none, are
  // not confined by the sessions it names
  private static bool OutsideDeclaredSession(RequestTargets      targets,
                                             IEnumerable<string> sessionIds)
    => targets.SessionId is not null && sessionIds.Any(sessionId => sessionId != targets.SessionId);

  // A session absent or that the caller cannot see comes before one the caller sees without the permission
  private static Refusal? RefusalOn(TargetKind                                           kind,
                                    IReadOnlyCollection<string>                          audited,
                                    IEnumerable<string>                                  sessionIds,
                                    IReadOnlyDictionary<string, IReadOnlyList<Decision>> decisions)
  {
    Refusal? forbidden = null;
    foreach (var sessionId in sessionIds)
    {
      if (!decisions.TryGetValue(sessionId,
                                 out var sessionDecisions))
      {
        return Refusal.Absent(kind,
                              audited,
                              "session not found");
      }

      foreach (var decision in sessionDecisions.Where(decision => !decision.IsAllowed))
      {
        if (decision.Outcome == DecisionOutcome.NotFound)
        {
          return Refusal.Absent(kind,
                                audited,
                                decision.Reason.ToString());
        }

        forbidden ??= new Refusal(kind,
                                  audited,
                                  decision.Outcome,
                                  decision.Reason.ToString());
      }
    }

    return forbidden;
  }
}
