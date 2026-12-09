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

using System.Threading.Tasks;

using ArmoniK.Core.Base.DataStructures;

using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;

using NUnit.Framework;

namespace ArmoniK.Core.Standalone.Tests;

[TestFixture]
public class StandaloneHealthTests
{
  [Test]
  public async Task ReadinessShouldBeUnhealthyWhileNoSlotRuns()
  {
    await using var root = new ServiceCollection().AddLogging()
                                                  .AddSingleton<InProcessAgents>()
                                                  .BuildServiceProvider();

    var supervisors = new IHostedService[]
                      {
                        new ComputeSlotSupervisor(0,
                                                  new StandaloneOptions(),
                                                  "/data",
                                                  new ConfigurationBuilder().Build(),
                                                  root),
                        new ComputeSlotSupervisor(1,
                                                  new StandaloneOptions(),
                                                  "/data",
                                                  new ConfigurationBuilder().Build(),
                                                  root),
                      };

    var result = await new ComputeSlotsHealthCheck(HealthCheckTag.Readiness,
                                                   supervisors).CheckHealthAsync(new HealthCheckContext())
                                                               .ConfigureAwait(false);

    Assert.Multiple(() =>
                    {
                      Assert.That(result.Status,
                                  Is.EqualTo(HealthStatus.Unhealthy));
                      Assert.That(result.Description,
                                  Does.Contain("slot 0")
                                      .And.Contain("slot 1"));
                    });
  }

  [Test]
  public async Task NotifyingAnUnknownAgentShouldDoNothing()
  {
    await using var root = new ServiceCollection().AddLogging()
                                                  .AddSingleton<InProcessAgents>()
                                                  .BuildServiceProvider();

    Assert.That(() => root.GetRequiredService<InProcessAgents>()
                          .NotifyAsync("unknown",
                                       default),
                Throws.Nothing);
  }
}
