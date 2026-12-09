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
using System.Threading.Tasks;

using ArmoniK.Core.Common.Storage;

using Microsoft.Extensions.DependencyInjection;

using NUnit.Framework;

namespace ArmoniK.Core.Adapters.Memory.Tests;

/// <summary>
///   Behaviors specific to the in-memory partition table
/// </summary>
[TestFixture]
public class MemoryPartitionTableTests
{
  [SetUp]
  public async Task SetUp()
  {
    provider_       = MemoryTablesProvider.Build();
    partitionTable_ = provider_.GetRequiredService<IPartitionTable>();
    await partitionTable_.Init(default)
                         .ConfigureAwait(false);
  }

  [TearDown]
  public void TearDown()
    => provider_?.Dispose();

  private ServiceProvider? provider_;
  private IPartitionTable? partitionTable_;

  private static PartitionData CreatePartition(string id)
    => new(id,
           new List<string>
           {
             "parent",
           },
           1,
           10,
           50,
           1,
           new PodConfiguration(new Dictionary<string, string>
                                {
                                  ["key"] = "value",
                                }));

  [Test]
  public async Task StoredPartitionsShouldNotShareStateWithCallers()
  {
    var partition = CreatePartition("partition");
    await partitionTable_!.CreatePartitionsAsync([partition])
                          .ConfigureAwait(false);

    // Mutating the written value does not change the stored one
    partition.ParentPartitionIds.Add("written");
    partition.PodConfiguration!.Configuration["key"] = "written";

    var read = await partitionTable_.ReadPartitionAsync("partition")
                                    .ConfigureAwait(false);

    // Mutating a read value does not change the stored one
    read.ParentPartitionIds.Add("read");
    read.PodConfiguration!.Configuration["key"] = "read";

    var reread = await partitionTable_.ReadPartitionAsync("partition")
                                      .ConfigureAwait(false);

    Assert.Multiple(() =>
                    {
                      Assert.That(reread.ParentPartitionIds,
                                  Is.EqualTo(new[]
                                             {
                                               "parent",
                                             }));
                      Assert.That(reread.PodConfiguration!.Configuration["key"],
                                  Is.EqualTo("value"));
                    });
  }

  [Test]
  public async Task PartitionsWithNullCollectionsShouldBeStored()
  {
    // Partitions deserialized from the configuration can hold null collections despite the annotations
    var partition = CreatePartition("partition") with
                    {
                      ParentPartitionIds = null!,
                      PodConfiguration = new PodConfiguration(null!),
                    };

    await partitionTable_!.CreatePartitionsAsync([partition])
                          .ConfigureAwait(false);

    var read = await partitionTable_.ReadPartitionAsync("partition")
                                    .ConfigureAwait(false);

    Assert.Multiple(() =>
                    {
                      Assert.That(read.ParentPartitionIds,
                                  Is.Null);
                      Assert.That(read.PodConfiguration!.Configuration,
                                  Is.Null);
                    });
  }

  [Test]
  public async Task DuplicateIdsShouldBeAccepted()
  {
    await partitionTable_!.CreatePartitionsAsync([CreatePartition("partition")])
                          .ConfigureAwait(false);

    Assert.That(await partitionTable_.ArePartitionsExistingAsync(["partition", "partition"])
                                     .ConfigureAwait(false),
                Is.True);
  }
}
