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

using ArmoniK.Api.gRPC.V1.Events;
using ArmoniK.Api.gRPC.V1.Sessions;
using ArmoniK.Core.Base;
using ArmoniK.Core.Common.gRPC;
using ArmoniK.Core.Common.gRPC.Services;
using ArmoniK.Core.Common.Injection;
using ArmoniK.Core.Common.Meter;
using ArmoniK.Core.Common.Pollster;
using ArmoniK.Core.Common.Storage;
using ArmoniK.Core.Common.Tests.Helpers;
using ArmoniK.Utils;

using Google.Protobuf.WellKnownTypes;

using Grpc.Core;
using Grpc.Net.Client;

using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.TestHost;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

using NUnit.Framework;

using TaskOptions = ArmoniK.Api.gRPC.V1.TaskOptions;

namespace ArmoniK.Core.Common.Tests;

[TestFixture(TestOf = typeof(GrpcEventsService))]
public class GrpcEventsServiceTests
{
  [SetUp]
  public void Setup()
  {
    helper_ = new TestDatabaseProvider(collection => collection.AddSingleton<IPullQueueStorage, SimplePullQueueStorage>()
                                                               .AddSingleton<IPushQueueStorage, SimplePushQueueStorage>()
                                                               .AddSingleton<IPartitionTable, SimplePartitionTable>()
                                                               .AddSingleton<Injection.Options.Submitter>()
                                                               .AddSingleton<MeterHolder>()
                                                               .AddSingleton<AgentIdentifier>()
                                                               .AddScoped(typeof(FunctionExecutionMetrics<>))
                                                               .AddHttpClient()
                                                               .AddTransient<ICancelledTaskNotifier, HttpCancelledTaskNotifier>()
                                                               .ValidateGrpcRequests()
                                                               .AddGrpc(options => options.Interceptors.Add<ExceptionInterceptor>()),
                                       builder => builder.UseRouting(),
                                       builder =>
                                       {
                                         builder.MapGrpcService<GrpcSessionsService>();
                                         builder.MapGrpcService<GrpcEventsService>();
                                       },
                                       useSingleNodeReplicaSet: true);

    helper_!.App.Start();

    var server = helper_!.App.GetTestServer();

    channel_ = GrpcChannel.ForAddress("http://localhost:9999",
                                      new GrpcChannelOptions
                                      {
                                        HttpHandler = server.CreateHandler(),
                                      });

    session_ = new Sessions.SessionsClient(channel_).CreateSession(new CreateSessionRequest
                                                                   {
                                                                     DefaultTaskOption = new TaskOptions
                                                                                         {
                                                                                           MaxRetries = 1,
                                                                                           Priority   = 2,
                                                                                           MaxDuration = new Duration
                                                                                                         {
                                                                                                           Seconds = 500,
                                                                                                           Nanos   = 0,
                                                                                                         },
                                                                                         },
                                                                   });
  }

  [TearDown]
  public void TearDown()
  {
    helper_?.App.DisposeAsync()
           .WaitSync();
    helper_?.Dispose();
  }

  private TestDatabaseProvider? helper_;
  private GrpcChannel?          channel_;
  private CreateSessionReply?   session_;

  [Test]
  [TestCase("",
            StatusCode.InvalidArgument)]
  [TestCase("SessionThatDoesNotExist",
            StatusCode.NotFound)]
  public void GetEventsOfMissingSessionShouldFail(string     sessionId,
                                                  StatusCode expected)
  {
    var eventsClient = new Events.EventsClient(channel_);

    var ex = Assert.ThrowsAsync<RpcException>(async () =>
                                              {
                                                using var call = eventsClient.GetEvents(new EventSubscriptionRequest
                                                                                        {
                                                                                          SessionId = sessionId,
                                                                                        },
                                                                                        deadline: DateTime.UtcNow.AddSeconds(10));
                                                await call.ResponseStream.MoveNext()
                                                          .ConfigureAwait(false);
                                              });

    Assert.That(ex!.StatusCode,
                Is.EqualTo(expected));
  }

  [Test]
  public void GetEventsOfExistingSessionShouldWaitForEvents()
  {
    var eventsClient = new Events.EventsClient(channel_);

    // No event comes in an empty session: the subscription lasts until its deadline
    var ex = Assert.ThrowsAsync<RpcException>(async () =>
                                              {
                                                using var call = eventsClient.GetEvents(new EventSubscriptionRequest
                                                                                        {
                                                                                          SessionId = session_!.SessionId,
                                                                                        },
                                                                                        deadline: DateTime.UtcNow.AddSeconds(2));
                                                await call.ResponseStream.MoveNext()
                                                          .ConfigureAwait(false);
                                              });

    Assert.That(ex!.StatusCode,
                Is.EqualTo(StatusCode.DeadlineExceeded));
  }
}
