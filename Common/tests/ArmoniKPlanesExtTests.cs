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
using System.IO;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Adapters.Memory;
using ArmoniK.Core.Base;
using ArmoniK.Core.Common.Enforcement;
using ArmoniK.Core.Common.gRPC.Services;
using ArmoniK.Core.Common.Injection;
using ArmoniK.Core.Common.Pollster;
using ArmoniK.Core.Common.Utils;

using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using NUnit.Framework;

using PollsterOptions = ArmoniK.Core.Common.Injection.Options.Pollster;

namespace ArmoniK.Core.Common.Tests;

/// <summary>
///   Checks that the registrations of the planes, completed as the hosts do, resolve all their dependencies
/// </summary>
[TestFixture]
public class ArmoniKPlanesExtTests
{
  /// <summary>
  ///   gRPC services mapped by <see cref="ArmoniKPlanesExt.MapArmoniKControlPlane" />. They are not registered in the
  ///   container: they are created with their dependencies on each call.
  /// </summary>
  private static readonly Type[] ControlPlaneServices =
  [
    typeof(GrpcSubmitterService), typeof(GrpcTasksService), typeof(GrpcSessionsService), typeof(GrpcResultsService), typeof(GrpcApplicationsService),
    typeof(GrpcAuthService), typeof(GrpcEventsService), typeof(GrpcPartitionsService), typeof(GrpcVersionsService), typeof(GrpcHealthChecksService),
  ];

  /// <summary>
  ///   Create a web application builder that validates the registrations when the application is built, with the
  ///   services that the hosts add around the planes: logging and storage adapters
  /// </summary>
  private static WebApplicationBuilder CreateBuilder()
  {
    var builder = WebApplication.CreateBuilder();
    builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
                                                {
                                                  // Resolving the pollster starts the agent server: use socket paths valid on every platform
                                                  ["ComputePlane:WorkerChannel:Address"] = Path.Combine(Path.GetTempPath(),
                                                                                                        $"{Guid.NewGuid():N}-worker.sock"),
                                                  ["ComputePlane:AgentChannel:Address"] = Path.Combine(Path.GetTempPath(),
                                                                                                       $"{Guid.NewGuid():N}-agent.sock"),
                                                });
    builder.Host.UseDefaultServiceProvider(options =>
                                           {
                                             options.ValidateOnBuild = true;
                                             options.ValidateScopes  = true;
                                           });

    builder.Services.AddSingleton<LoggerInit>()
           .AddSingleton<ILogger>(NullLogger.Instance)
           .AddMemoryTables()
           .AddSingleton<QueueStorage>()
           .AddSingleton<IPushQueueStorage>(sp => sp.GetRequiredService<QueueStorage>())
           .AddSingleton<IPullQueueStorage>(sp => sp.GetRequiredService<QueueStorage>())
           .AddSingleton<IObjectStorage, ObjectStorage>();

    return builder;
  }

  [TestCase("None")]
  [TestCase("Xfcc")]
  public async Task ControlPlaneShouldResolveItsServices(string authentication)
  {
    var builder = CreateBuilder();
    builder.Configuration["Authorization:Authentication"] = authentication;
    builder.Services.AddArmoniKControlPlane(builder.Configuration)
           .AddArmoniKAuthorization(builder.Configuration,
                                    NullLogger.Instance);

    await using var app   = builder.Build();
    using var       scope = app.Services.CreateScope();

    Assert.Multiple(() =>
                    {
                      foreach (var service in ControlPlaneServices)
                      {
                        Assert.That(() => ActivatorUtilities.CreateInstance(scope.ServiceProvider,
                                                                            service),
                                    Throws.Nothing,
                                    service.Name);
                      }
                    });
  }

  [Test]
  public async Task ComputePlaneShouldResolveItsServices()
  {
    var builder = CreateBuilder();
    builder.Services.AddArmoniKComputePlane(builder.Configuration,
                                            new PollsterOptions
                                            {
                                              PartitionId = "Partition",
                                            });

    await using var app = builder.Build();

    Assert.That(() => app.Services.GetRequiredService<Common.Pollster.Pollster>(),
                Throws.Nothing);
  }

  [Test]
  public async Task CancelledTaskNotifierRegisteredBeforeShouldBeKept()
  {
    var builder = CreateBuilder();
    builder.Services.AddTransient<ICancelledTaskNotifier, NoopNotifier>()
           .AddArmoniKControlPlane(builder.Configuration);

    await using var app = builder.Build();

    Assert.That(app.Services.GetRequiredService<ICancelledTaskNotifier>(),
                Is.InstanceOf<NoopNotifier>());
  }

  private sealed class NoopNotifier : ICancelledTaskNotifier
  {
    public Task NotifyAsync(string            ownerPodId,
                            CancellationToken cancellationToken)
      => Task.CompletedTask;
  }
}
