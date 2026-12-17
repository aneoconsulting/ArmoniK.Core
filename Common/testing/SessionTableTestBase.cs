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

using ArmoniK.Api.gRPC.V1.Sessions;
using ArmoniK.Api.gRPC.V1.SortDirection;
using ArmoniK.Api.gRPC.V1.Submitter;
using ArmoniK.Core.Authorization;
using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.Enforcement;
using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.gRPC;
using ArmoniK.Core.Common.gRPC.Convertors;
using ArmoniK.Core.Common.Storage;

using Microsoft.Extensions.Diagnostics.HealthChecks;

using NUnit.Framework;

namespace ArmoniK.Core.Common.Testing;

[TestFixture]
public class SessionTableTestBase
{
  [SetUp]
  public async Task SetUp()
  {
    GetSessionTableInstance();

    if (!RunTests || CheckForSkipSetup())
    {
      return;
    }

    await SessionTable!.Init(CancellationToken.None)
                       .ConfigureAwait(false);

    rootSessionId1_ = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "part1",
                                                                "part2",
                                                              },
                                                              Options,
                                                              null,
                                                              [],
                                                              CancellationToken.None)
                                         .ConfigureAwait(false);

    await SessionTable!.SetSessionDataAsync(new[]
                                            {
                                              "part1",
                                              "part2",
                                            },
                                            Options,
                                            null,
                                            [],
                                            CancellationToken.None)
                       .ConfigureAwait(false);

    rootSessionId2_ = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "part1",
                                                                "part2",
                                                              },
                                                              Options,
                                                              null,
                                                              [],
                                                              CancellationToken.None)
                                         .ConfigureAwait(false);

    await SessionTable!.SetSessionDataAsync(new[]
                                            {
                                              "part1",
                                              "part2",
                                            },
                                            Options with
                                            {
                                              ApplicationName = "ApplicationName2",
                                              ApplicationVersion = "ApplicationVersion2",
                                            },
                                            null,
                                            [],
                                            CancellationToken.None)
                       .ConfigureAwait(false);

    await SessionTable.CancelSessionAsync(rootSessionId2_,
                                          CancellationToken.None)
                      .ConfigureAwait(false);
  }

  [TearDown]
  public virtual void TearDown()
  {
    SessionTable = null;
    RunTests     = false;
  }

  private static readonly TaskOptions Options = new(new Dictionary<string, string>
                                                    {
                                                      {
                                                        "key1", "val1"
                                                      },
                                                    },
                                                    TimeSpan.FromMinutes(1),
                                                    2,
                                                    1,
                                                    "part1",
                                                    "ApplicationName",
                                                    "ApplicationVersion",
                                                    "",
                                                    "",
                                                    "");

  private static bool CheckForSkipSetup()
  {
    var category = TestContext.CurrentContext.Test.Properties.Get("Category") as string;
    return category is "SkipSetUp";
  }

  protected ISessionTable? SessionTable;

  protected bool RunTests;

  private string? rootSessionId1_;
  private string? rootSessionId2_;

  public virtual void GetSessionTableInstance()
  {
  }

  [Test]
  public async Task AuthorizationFieldsRoundTrip()
  {
    if (RunTests)
    {
      var sessionId = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "part1",
                                                              },
                                                              Options,
                                                              "oid:alice",
                                                              new[]
                                                              {
                                                                "role:team",
                                                                "*",
                                                              },
                                                              CancellationToken.None)
                                         .ConfigureAwait(false);

      var session = await SessionTable.GetSessionAsync(sessionId,
                                                       CancellationToken.None)
                                      .ConfigureAwait(false);
      var legacy = await SessionTable.GetSessionAsync(rootSessionId1_!,
                                                      CancellationToken.None)
                                     .ConfigureAwait(false);

      Assert.That(session.Owner,
                  Is.EqualTo("oid:alice"));
      Assert.That(session.CreatedUnder,
                  Is.EqualTo(new[]
                             {
                               "role:team",
                               "*",
                             }));
      Assert.That(session.SharedWith,
                  Is.Empty);
      Assert.That(session.DelegatedTo,
                  Is.Empty);
      Assert.That(legacy.Owner,
                  Is.Null);
      Assert.That(legacy.CreatedUnder,
                  Is.Empty);
    }
  }

  // Each condition form, translated by the decision engine and run by the storage
  [TestCase("session.owner == request.caller",
            "owned")]
  [TestCase("\"role:team\" in session.createdUnder",
            "owned")]
  [TestCase("\"role:other\" in session.createdUnder",
            "owned,shared")]
  [TestCase("grant.principal in session.createdUnder",
            "owned")]
  [TestCase("request.caller in session.sharedWith",
            "shared")]
  [TestCase("request.caller in session.delegatedTo",
            "delegated")]
  [TestCase("grant.principal in session.sharedWith",
            "shared")]
  [TestCase("grant.principal in session.delegatedTo",
            "delegated")]
  [TestCase("session.owner == request.caller && grant.principal in session.createdUnder",
            "owned")]
  [TestCase("session.owner == request.caller && \"role:other\" in session.createdUnder",
            "owned")]
  [TestCase("request.caller in session.sharedWith && \"role:team\" in session.createdUnder",
            "")]
  [TestCase("request.partition == \"part1\"",
            "")]
  public async Task ConditionPredicatesSelectTheSessionsTheyHoldOn(string condition,
                                                                   string expected)
  {
    if (RunTests)
    {
      var ids = new Dictionary<string, string>
                {
                  ["owned"] = await SessionTable!.SetSessionDataAsync(new[]
                                                                      {
                                                                        "part1",
                                                                      },
                                                                      Options,
                                                                      "oid:alice",
                                                                      new[]
                                                                      {
                                                                        "role:team",
                                                                        "role:other",
                                                                      },
                                                                      CancellationToken.None)
                                                 .ConfigureAwait(false),
                  ["shared"] = await SessionTable.SetSessionDataAsync(new[]
                                                                      {
                                                                        "part1",
                                                                      },
                                                                      Options,
                                                                      "oid:bob",
                                                                      new[]
                                                                      {
                                                                        "role:other",
                                                                      },
                                                                      CancellationToken.None)
                                                 .ConfigureAwait(false),
                  ["delegated"] = await SessionTable.SetSessionDataAsync(new[]
                                                                         {
                                                                           "part1",
                                                                         },
                                                                         Options,
                                                                         "oid:bob",
                                                                         Array.Empty<string>(),
                                                                         CancellationToken.None)
                                                    .ConfigureAwait(false),
                  ["legacy"] = rootSessionId1_!,
                };

      await SessionTable.UpdateOneSessionAsync(ids["shared"],
                                               null,
                                               new UpdateDefinition<SessionData>().Set(session => session.SharedWith,
                                                                                       new List<string>
                                                                                       {
                                                                                         "oid:alice",
                                                                                         "role:team",
                                                                                       }))
                        .ConfigureAwait(false);
      await SessionTable.UpdateOneSessionAsync(ids["delegated"],
                                               null,
                                               new UpdateDefinition<SessionData>().Set(session => session.DelegatedTo,
                                                                                       new List<string>
                                                                                       {
                                                                                         "oid:alice",
                                                                                         "role:team",
                                                                                       }))
                        .ConfigureAwait(false);

      var predicate = SessionPredicate.FromCondition(Condition.Parse(condition),
                                                     SessionDataFields.Fields,
                                                     Principal.Parse("oid:alice"),
                                                     Principal.Parse("role:team"));

      var found = await SessionTable.FindSessionsAsync(predicate,
                                                       session => session.SessionId)
                                    .ToListAsync()
                                    .ConfigureAwait(false);

      Assert.That(ids.Where(pair => found.Contains(pair.Value))
                     .Select(pair => pair.Key),
                  Is.EquivalentTo(expected.Split(',',
                                                 StringSplitOptions.RemoveEmptyEntries)));
    }
  }

  [Test]
  public async Task CombinedConditionPredicatesRun()
  {
    if (RunTests)
    {
      var owned = await SessionTable!.SetSessionDataAsync(new[]
                                                          {
                                                            "part1",
                                                          },
                                                          Options,
                                                          "oid:alice",
                                                          new[]
                                                          {
                                                            "role:team",
                                                          },
                                                          CancellationToken.None)
                                     .ConfigureAwait(false);

      var any = SessionPredicate.Any(new[]
                                     {
                                       SessionPredicate.FromCondition(Condition.Parse("request.caller in session.sharedWith"),
                                                                      SessionDataFields.Fields,
                                                                      Principal.Parse("oid:alice"),
                                                                      Principal.Parse("role:team")),
                                       SessionPredicate.FromCondition(Condition.Parse("session.owner == request.caller"),
                                                                      SessionDataFields.Fields,
                                                                      Principal.Parse("oid:alice"),
                                                                      Principal.Parse("role:team")),
                                     });
      var none = SessionPredicate.Any(Array.Empty<Expression<Func<SessionData, bool>>>());

      Assert.That(await SessionTable.FindSessionsAsync(any,
                                                       session => session.SessionId)
                                    .ToListAsync()
                                    .ConfigureAwait(false),
                  Does.Contain(owned));
      Assert.That(await SessionTable.FindSessionsAsync(none,
                                                       session => session.SessionId)
                                    .ToListAsync()
                                    .ConfigureAwait(false),
                  Is.Empty);
    }
  }

  [Test]
  [Category("SkipSetUp")]
  public async Task InitShouldSucceed()
  {
    if (RunTests)
    {
      Assert.That((await SessionTable!.Check(HealthCheckTag.Liveness)
                                      .ConfigureAwait(false)).Status,
                  Is.Not.EqualTo(HealthStatus.Healthy));
      Assert.That((await SessionTable.Check(HealthCheckTag.Readiness)
                                     .ConfigureAwait(false)).Status,
                  Is.Not.EqualTo(HealthStatus.Healthy));
      Assert.That((await SessionTable.Check(HealthCheckTag.Startup)
                                     .ConfigureAwait(false)).Status,
                  Is.Not.EqualTo(HealthStatus.Healthy));

      await SessionTable.Init(CancellationToken.None)
                        .ConfigureAwait(false);

      Assert.That((await SessionTable.Check(HealthCheckTag.Liveness)
                                     .ConfigureAwait(false)).Status,
                  Is.EqualTo(HealthStatus.Healthy));
      Assert.That((await SessionTable.Check(HealthCheckTag.Readiness)
                                     .ConfigureAwait(false)).Status,
                  Is.EqualTo(HealthStatus.Healthy));
      Assert.That((await SessionTable.Check(HealthCheckTag.Startup)
                                     .ConfigureAwait(false)).Status,
                  Is.EqualTo(HealthStatus.Healthy));
    }
  }

  [Test]
  public async Task IsSessionCancelledAsyncShouldSucceed()
  {
    if (RunTests)
    {
      var res = await SessionTable!.IsSessionCancelledAsync(rootSessionId1_!,
                                                            CancellationToken.None)
                                   .ConfigureAwait(false);
      Assert.That(res,
                  Is.False);
    }
  }

  [Test]
  public void IsSessionCancelledAsyncShouldFail()
  {
    if (RunTests)
    {
      Assert.ThrowsAsync<SessionNotFoundException>(async () =>
                                                   {
                                                     await SessionTable!.IsSessionCancelledAsync("BadSessionId",
                                                                                                 CancellationToken.None)
                                                                        .ConfigureAwait(false);
                                                   });
    }
  }

  [Test]
  public async Task GetDefaultTaskOptionAsyncShouldSucceed()
  {
    if (RunTests)
    {
      var res = await SessionTable!.GetDefaultTaskOptionAsync(rootSessionId1_!,
                                                              CancellationToken.None)
                                   .ConfigureAwait(false);
      Assert.That(res,
                  Is.Not.Null);
    }
  }

  [Test]
  public void GetDefaultTaskOptionAsyncShouldFail()
  {
    if (RunTests)
    {
      Assert.ThrowsAsync<SessionNotFoundException>(async () =>
                                                   {
                                                     await SessionTable!.GetDefaultTaskOptionAsync("BadSessionId",
                                                                                                   CancellationToken.None)
                                                                        .ConfigureAwait(false);
                                                   });
    }
  }

  [Test]
  public async Task CancelSessionAsyncShouldSucceed()
  {
    if (RunTests)
    {
      var sessionData = await SessionTable!.CancelSessionAsync(rootSessionId1_!,
                                                               CancellationToken.None)
                                           .ConfigureAwait(false);

      Assert.That(sessionData.Status,
                  Is.EqualTo(SessionStatus.Cancelled));

      var wasSessionCanceled = await SessionTable!.IsSessionCancelledAsync(rootSessionId1_!,
                                                                           CancellationToken.None)
                                                  .ConfigureAwait(false);
      Assert.That(wasSessionCanceled,
                  Is.True);
    }
  }

  [Test]
  public void CancelSessionAsyncShouldFail()
  {
    if (RunTests)
    {
      Assert.ThrowsAsync<SessionNotFoundException>(async () =>
                                                   {
                                                     await SessionTable!.CancelSessionAsync("BadSessionId",
                                                                                            CancellationToken.None)
                                                                        .ConfigureAwait(false);
                                                   });
    }
  }

  [Test]
  public async Task CancelCancelledSessionAsyncShouldFail()
  {
    if (RunTests)
    {
      await SessionTable!.CancelSessionAsync(rootSessionId1_!,
                                             CancellationToken.None)
                         .ConfigureAwait(false);

      Assert.ThrowsAsync<InvalidSessionTransitionException>(async () =>
                                                            {
                                                              await SessionTable!.CancelSessionAsync(rootSessionId1_!,
                                                                                                     CancellationToken.None)
                                                                                 .ConfigureAwait(false);
                                                            });
    }
  }


  [Test]
  public async Task DeleteSessionAsyncShouldSucceed()
  {
    if (RunTests)
    {
      var res = SessionTable!.DeleteSessionAsync(rootSessionId1_!,
                                                 CancellationToken.None);
      await res.ConfigureAwait(false);

      Assert.That(res.IsCompletedSuccessfully,
                  Is.True);
    }
  }

  [Test]
  public async Task DeleteSessionAsyncShouldNotThrow()
  {
    if (RunTests)
    {
      await SessionTable!.DeleteSessionAsync("BadSessionId",
                                             CancellationToken.None)
                         .ConfigureAwait(false);
    }
  }

  [Test]
  public async Task ListSessionAsyncShouldSucceed()
  {
    if (RunTests)
    {
      var res = await SessionTable!.ListSessionsAsync(new SessionFilter
                                                      {
                                                        Included = new SessionFilter.Types.StatusesRequest
                                                                   {
                                                                     Statuses =
                                                                     {
                                                                       Api.gRPC.V1.SessionStatus.Running,
                                                                     },
                                                                   },
                                                      },
                                                      CancellationToken.None)
                                   .ToListAsync()
                                   .ConfigureAwait(false);

      Assert.That(res.Count,
                  Is.EqualTo(3));
    }
  }

  [Test]
  public async Task ListSessionAsyncShouldSucceed2()
  {
    if (RunTests)
    {
      var res = await SessionTable!.ListSessionsAsync(new SessionFilter
                                                      {
                                                        Sessions =
                                                        {
                                                          rootSessionId1_!,
                                                        },
                                                      },
                                                      CancellationToken.None)
                                   .ToListAsync()
                                   .ConfigureAwait(false);

      Assert.That(res.Count,
                  Is.EqualTo(1));
    }
  }

  [Test]
  public async Task ListSessionAsyncShouldFail()
  {
    if (RunTests)
    {
      var res = await SessionTable!.ListSessionsAsync(new SessionFilter
                                                      {
                                                        Sessions =
                                                        {
                                                          "SessionIdDoesNotExist",
                                                        },
                                                      },
                                                      CancellationToken.None)
                                   .ToListAsync()
                                   .ConfigureAwait(false);

      Assert.That(res,
                  Is.Empty);
    }
  }

  [Test]
  public async Task ListSessionAsyncFilterApplicationNameShouldSucceed()
  {
    if (RunTests)
    {
      var res = (await SessionTable!.ListSessionsAsync(data => data.Options.ApplicationName == "ApplicationName",
                                                       data => data.Status,
                                                       true,
                                                       0,
                                                       3,
                                                       CancellationToken.None)
                                    .ConfigureAwait(false)).sessions.ToList();

      Assert.That(res.Count,
                  Is.EqualTo(3));
    }
  }

  [Test]
  public async Task ListSessionAsyncFilterApplicationNameAndSessionIdShouldSucceed()
  {
    if (RunTests)
    {
      var res = (await SessionTable!.ListSessionsAsync(data => data.Options.ApplicationName == "ApplicationName" && data.SessionId == rootSessionId1_!,
                                                       data => data.Status,
                                                       true,
                                                       0,
                                                       3,
                                                       CancellationToken.None)
                                    .ConfigureAwait(false)).sessions.ToList();


      Assert.That(res.Count,
                  Is.EqualTo(1));
    }
  }

  [Test]
  public async Task ListSessionAsyncFilterApplicationNameAndStatusShouldSucceed()
  {
    if (RunTests)
    {
      var res = (await SessionTable!.ListSessionsAsync(data => data.Options.ApplicationName == "ApplicationName" && data.Status == SessionStatus.Running,
                                                       data => data.Status,
                                                       true,
                                                       0,
                                                       3,
                                                       CancellationToken.None)
                                    .ConfigureAwait(false)).sessions.ToList();

      Assert.That(res.Count,
                  Is.EqualTo(2));
    }
  }

  [Test]
  public async Task ListSessionAsyncNoFilterShouldSucceed()
  {
    if (RunTests)
    {
      var res = (await SessionTable!.ListSessionsAsync(data => true,
                                                       data => data.Status,
                                                       true,
                                                       0,
                                                       3,
                                                       CancellationToken.None)
                                    .ConfigureAwait(false)).sessions.ToList();

      Assert.That(res.Count,
                  Is.EqualTo(3));
    }
  }


  [Test]
  public async Task ListSessionAsyncTaskOptionsOptions()
  {
    if (RunTests)
    {
      var req = new ListSessionsRequest
                {
                  Sort = new ListSessionsRequest.Types.Sort
                         {
                           Direction = SortDirection.Asc,
                           Field = new SessionField
                                   {
                                     TaskOptionGenericField = new TaskOptionGenericField
                                                              {
                                                                Field = "key1",
                                                              },
                                   },
                         },
                };

      var res = (await SessionTable!.ListSessionsAsync(data => true,
                                                       req.Sort.ToField(),
                                                       false,
                                                       0,
                                                       3,
                                                       CancellationToken.None)
                                    .ConfigureAwait(false)).sessions.ToList();

      Assert.That(res.Count,
                  Is.EqualTo(3));
    }
  }

  [Test]
  public async Task SessionLifeCycle()
  {
    if (RunTests)
    {
      var sessionId = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "partition",
                                                              },
                                                              Options,
                                                              null,
                                                              [])
                                         .ConfigureAwait(false);

      var session = await SessionTable.PauseSessionAsync(sessionId)
                                      .ConfigureAwait(false);

      Assert.That(SessionStatus.Paused,
                  Is.EqualTo(session.Status));

      session = await SessionTable.GetSessionAsync(sessionId)
                                  .ConfigureAwait(false);

      Assert.That(SessionStatus.Paused,
                  Is.EqualTo(session.Status));

      session = await SessionTable.ResumeSessionAsync(sessionId)
                                  .ConfigureAwait(false);

      Assert.That(SessionStatus.Running,
                  Is.EqualTo(session.Status));

      session = await SessionTable.CloseSessionAsync(sessionId,
                                                     session.CreationDate)
                                  .ConfigureAwait(false);

      Assert.That(SessionStatus.Closed,
                  Is.EqualTo(session.Status));
      Assert.That(session.ClosureDate,
                  Is.Not.Null);

      session = await SessionTable.GetSessionAsync(sessionId)
                                  .ConfigureAwait(false);

      Assert.That(SessionStatus.Closed,
                  Is.EqualTo(session.Status));

      session = await SessionTable.PurgeSessionAsync(sessionId,
                                                     session.CreationDate)
                                  .ConfigureAwait(false);

      Assert.That(SessionStatus.Purged,
                  Is.EqualTo(session.Status));
      Assert.That(session.PurgeDate,
                  Is.Not.Null);

      session = await SessionTable.GetSessionAsync(sessionId)
                                  .ConfigureAwait(false);

      Assert.That(SessionStatus.Purged,
                  Is.EqualTo(session.Status));
      Assert.That(session.PurgeDate,
                  Is.Not.Null);


      await SessionTable.DeleteSessionAsync(sessionId)
                        .ConfigureAwait(false);

      // A session can be deleted twice

      await SessionTable.DeleteSessionAsync(sessionId,
                                            CancellationToken.None)
                        .ConfigureAwait(false);
      // A deleted session cannot be purged
      Assert.ThrowsAsync<SessionNotFoundException>(async () =>
                                                   {
                                                     await SessionTable.PurgeSessionAsync(sessionId,
                                                                                          session.CreationDate,
                                                                                          CancellationToken.None)
                                                                       .ConfigureAwait(false);
                                                   });
    }
  }


  [Test]
  public async Task StopSubmissionShouldSucceed()
  {
    if (RunTests)
    {
      var sessionId = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "partition",
                                                              },
                                                              Options,
                                                              null,
                                                              [])
                                         .ConfigureAwait(false);

      var session = await SessionTable.GetSessionAsync(sessionId)
                                      .ConfigureAwait(false);

      Assert.That(session.WorkerSubmission,
                  Is.True);
      Assert.That(session.ClientSubmission,
                  Is.True);

      session = await SessionTable.StopSubmissionAsync(sessionId,
                                                       true,
                                                       false)
                                  .ConfigureAwait(false);

      Assert.That(session.WorkerSubmission,
                  Is.True);
      Assert.That(session.ClientSubmission,
                  Is.False);

      session = await SessionTable.StopSubmissionAsync(sessionId,
                                                       false,
                                                       true)
                                  .ConfigureAwait(false);
      Assert.That(session.WorkerSubmission,
                  Is.False);
      Assert.That(session.ClientSubmission,
                  Is.False);
    }
  }


  [Test]
  public async Task StopBothSubmissionShouldSucceed()
  {
    if (RunTests)
    {
      var sessionId = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "partition",
                                                              },
                                                              Options,
                                                              null,
                                                              [])
                                         .ConfigureAwait(false);

      var session = await SessionTable.GetSessionAsync(sessionId)
                                      .ConfigureAwait(false);

      Assert.That(session.WorkerSubmission,
                  Is.True);
      Assert.That(session.ClientSubmission,
                  Is.True);

      session = await SessionTable.StopSubmissionAsync(sessionId,
                                                       false,
                                                       false)
                                  .ConfigureAwait(false);
      // stopping with bath false should not modify submission properties
      Assert.That(session.WorkerSubmission,
                  Is.True);
      Assert.That(session.ClientSubmission,
                  Is.True);

      session = await SessionTable.StopSubmissionAsync(sessionId,
                                                       true,
                                                       true)
                                  .ConfigureAwait(false);

      Assert.That(session.WorkerSubmission,
                  Is.False);
      Assert.That(session.ClientSubmission,
                  Is.False);

      session = await SessionTable.StopSubmissionAsync(sessionId,
                                                       true,
                                                       true)
                                  .ConfigureAwait(false);
      // stopping submission a second time should work
      Assert.That(session.WorkerSubmission,
                  Is.False);
      Assert.That(session.ClientSubmission,
                  Is.False);

      session = await SessionTable.StopSubmissionAsync(sessionId,
                                                       false,
                                                       false)
                                  .ConfigureAwait(false);
      // stopping with bath false should not modify submission properties
      Assert.That(session.WorkerSubmission,
                  Is.False);
      Assert.That(session.ClientSubmission,
                  Is.False);
    }
  }

  [Test]
  public async Task CancelPurgedSessionShouldThrow()
  {
    if (RunTests)
    {
      var sessionId = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "partition",
                                                              },
                                                              Options,
                                                              null,
                                                              [])
                                         .ConfigureAwait(false);


      var session = await SessionTable.GetSessionAsync(sessionId)
                                      .ConfigureAwait(false);

      await SessionTable.CloseSessionAsync(sessionId,
                                           session.CreationDate,
                                           CancellationToken.None)
                        .ConfigureAwait(false);

      session = await SessionTable.GetSessionAsync(sessionId)
                                  .ConfigureAwait(false);

      Assert.That(session.Status,
                  Is.EqualTo(SessionStatus.Closed));

      await SessionTable.PurgeSessionAsync(sessionId,
                                           session.CreationDate,
                                           CancellationToken.None)
                        .ConfigureAwait(false);

      session = await SessionTable.GetSessionAsync(sessionId)
                                  .ConfigureAwait(false);

      Assert.That(session.Status,
                  Is.EqualTo(SessionStatus.Purged));

      Assert.ThrowsAsync<InvalidSessionTransitionException>(async () =>
                                                            {
                                                              await SessionTable.CancelSessionAsync(sessionId,
                                                                                                    CancellationToken.None)
                                                                                .ConfigureAwait(false);
                                                            });
    }
  }

  [Test]
  public async Task CloseClosedSessionShouldThrow()
  {
    if (RunTests)
    {
      var sessionId = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "partition",
                                                              },
                                                              Options,
                                                              null,
                                                              [])
                                         .ConfigureAwait(false);


      var session = await SessionTable.GetSessionAsync(sessionId)
                                      .ConfigureAwait(false);

      await SessionTable.CloseSessionAsync(sessionId,
                                           session.CreationDate,
                                           CancellationToken.None)
                        .ConfigureAwait(false);

      session = await SessionTable.GetSessionAsync(sessionId)
                                  .ConfigureAwait(false);

      Assert.That(session.Status,
                  Is.EqualTo(SessionStatus.Closed));

      Assert.ThrowsAsync<InvalidSessionTransitionException>(async () =>
                                                            {
                                                              await SessionTable.CloseSessionAsync(sessionId,
                                                                                                   session.CreationDate,
                                                                                                   CancellationToken.None)
                                                                                .ConfigureAwait(false);
                                                            });
    }
  }

  [Test]
  public async Task CancelDeletedSessionShouldThrow()
  {
    if (RunTests)
    {
      var sessionId = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "partition",
                                                              },
                                                              Options,
                                                              null,
                                                              [])
                                         .ConfigureAwait(false);

      await SessionTable.DeleteSessionAsync(sessionId,
                                            CancellationToken.None)
                        .ConfigureAwait(false);

      Assert.ThrowsAsync<SessionNotFoundException>(async () =>
                                                   {
                                                     await SessionTable.CancelSessionAsync(sessionId,
                                                                                           CancellationToken.None)
                                                                       .ConfigureAwait(false);
                                                   });
    }
  }

  [Test]
  public async Task UpdateOneSessionAsyncShouldReturnDataBeforeUpdateWhenBeforeIsTrue()
  {
    if (RunTests)
    {
      var sessionId = await SessionTable!.SetSessionDataAsync(new[]
                                                              {
                                                                "partition",
                                                              },
                                                              Options,
                                                              null,
                                                              [])
                                         .ConfigureAwait(false);

      var before = await SessionTable!.UpdateOneSessionAsync(sessionId,
                                                             null,
                                                             new UpdateDefinition<SessionData>().Set(s => s.ClientSubmission,
                                                                                                     false),
                                                             true,
                                                             CancellationToken.None)
                                      .ConfigureAwait(false);

      Assert.That(before,
                  Is.Not.Null);
      Assert.That(before!.ClientSubmission,
                  Is.True);

      var after = await SessionTable!.GetSessionAsync(sessionId,
                                                      CancellationToken.None)
                                     .ConfigureAwait(false);
      Assert.That(after.ClientSubmission,
                  Is.False);
    }
  }

  [Test]
  public async Task ListSessionsAsyncContainsShouldNotMatchLikeWildcard()
  {
    if (RunTests)
    {
      // "Filter_test" has a literal underscore; "FilterXtest" has 'X' in the same position.
      // Contains("Filter_") must match only the session with the literal underscore.
      // Without LIKE-escaping the underscore becomes a single-character wildcard and both sessions would match.
      await SessionTable!.SetSessionDataAsync(new[]
                                              {
                                                "partition",
                                              },
                                              Options with
                                              {
                                                ApplicationName = "Filter_test",
                                              },
                                              null,
                                              [])
                         .ConfigureAwait(false);

      await SessionTable!.SetSessionDataAsync(new[]
                                              {
                                                "partition",
                                              },
                                              Options with
                                              {
                                                ApplicationName = "FilterXtest",
                                              },
                                              null,
                                              [])
                         .ConfigureAwait(false);

      var (sessions, count) = await SessionTable!.ListSessionsAsync(data => data.Options.ApplicationName.Contains("Filter_"),
                                                                    data => data.SessionId,
                                                                    false,
                                                                    0,
                                                                    10,
                                                                    CancellationToken.None)
                                                 .ConfigureAwait(false);

      Assert.That(count,
                  Is.EqualTo(1));
      Assert.That(sessions.Single()
                          .Options.ApplicationName,
                  Is.EqualTo("Filter_test"));
    }
  }

  [Test]
  public async Task ListSessionsAsyncOrderByTaskOptionShouldSucceed()
  {
    if (RunTests)
    {
      // Ordering on a task option, rather than on a column, is the only shape that makes the order-by
      // contribute a parameter of its own. It is therefore the only way to notice a paginated read
      // handing the wrong parameters to its count or to its page.
      await SessionTable!.SetSessionDataAsync(new[]
                                              {
                                                "partition",
                                              },
                                              Options with
                                              {
                                                ApplicationName = "OrderByOption",
                                                Options = new Dictionary<string, string>
                                                          {
                                                            {
                                                              "sortkey", "b"
                                                            },
                                                          },
                                              },
                                              null,
                                              [])
                         .ConfigureAwait(false);

      await SessionTable!.SetSessionDataAsync(new[]
                                              {
                                                "partition",
                                              },
                                              Options with
                                              {
                                                ApplicationName = "OrderByOption",
                                                Options = new Dictionary<string, string>
                                                          {
                                                            {
                                                              "sortkey", "a"
                                                            },
                                                          },
                                              },
                                              null,
                                              [])
                         .ConfigureAwait(false);

      var (sessions, count) = await SessionTable!.ListSessionsAsync(data => data.Options.ApplicationName == "OrderByOption",
                                                                    data => data.Options.Options["sortkey"],
                                                                    true,
                                                                    0,
                                                                    10,
                                                                    CancellationToken.None)
                                                 .ConfigureAwait(false);

      // The count must see the filter, and the page must see both the filter and the sort key.
      Assert.That(count,
                  Is.EqualTo(2));
      Assert.That(sessions.Select(session => session.Options.Options["sortkey"]),
                  Is.EqualTo(new[]
                             {
                               "a",
                               "b",
                             }));
    }
  }
}
