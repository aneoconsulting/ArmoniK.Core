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

using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Base.DataStructures;

using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;

namespace ArmoniK.Core.Standalone;

/// <summary>
///   Combines the health of the compute slots, so that the health checks of the host also cover the slots
/// </summary>
/// <remarks>
///   Healthy when every slot is healthy, degraded when only some are, and unhealthy when none is, for instance when no
///   worker is connected.
/// </remarks>
internal sealed class ComputeSlotsHealthCheck : IHealthCheck
{
  private readonly ComputeSlotSupervisor[] supervisors_;
  private readonly HealthCheckTag          tag_;

  /// <summary>
  ///   Creates the health check of the compute slots
  /// </summary>
  /// <param name="tag">Kind of health check forwarded to the slots</param>
  /// <param name="hostedServices">Hosted services of the host, among which the supervisors of the slots</param>
  public ComputeSlotsHealthCheck(HealthCheckTag              tag,
                                 IEnumerable<IHostedService> hostedServices)
  {
    tag_ = tag;
    supervisors_ = hostedServices.OfType<ComputeSlotSupervisor>()
                                 .ToArray();
  }

  /// <inheritdoc />
  public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context,
                                                        CancellationToken  cancellationToken = default)
  {
    var results = await Task.WhenAll(supervisors_.Select(supervisor => supervisor.Check(tag_)))
                            .ConfigureAwait(false);

    var unhealthy = supervisors_.Zip(results)
                                .Where(pair => pair.Second.Status != HealthStatus.Healthy)
                                .Select(pair => $"slot {pair.First.Slot}: {pair.Second.Description}")
                                .ToList();

    if (unhealthy.Count == 0)
    {
      return HealthCheckResult.Healthy($"{supervisors_.Length} compute slots are healthy");
    }

    var description = string.Join("; ",
                                  unhealthy);
    return unhealthy.Count < supervisors_.Length
             ? HealthCheckResult.Degraded(description)
             : HealthCheckResult.Unhealthy(description);
  }
}
