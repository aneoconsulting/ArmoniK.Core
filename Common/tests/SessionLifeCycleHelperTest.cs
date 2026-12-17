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
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Common.Exceptions;
using ArmoniK.Core.Common.Storage;

using Moq;

using NUnit.Framework;

using TaskOptions = ArmoniK.Core.Base.DataStructures.TaskOptions;

namespace ArmoniK.Core.Common.Tests;

[TestFixture(TestOf = typeof(SessionLifeCycleHelper))]
public class SessionLifeCycleHelperTest
{
  private const string DefaultPartition = "default";

  private static readonly object[] NoPartitionDeclared =
  [
    Array.Empty<string>(), new[]
                           {
                             "",
                           },
    new[]
    {
      "",
      "",
    },
  ];

  [TestCaseSource(nameof(NoPartitionDeclared))]
  public void ASessionDeclaringNoPartitionIsPutInTheDefaultOne(string[] declared)
    => Assert.That(SessionLifeCycleHelper.EffectivePartitions(declared,
                                                              DefaultPartition),
                   Is.EquivalentTo(new[]
                                   {
                                     DefaultPartition,
                                   }));

  [Test]
  public void TheDeclaredPartitionsAreKeptWithoutDuplicates()
    => Assert.That(SessionLifeCycleHelper.EffectivePartitions(["a", "b", "a"],
                                                              DefaultPartition),
                   Is.EquivalentTo(new[]
                                   {
                                     "a",
                                     "b",
                                   }));

  [TestCaseSource(nameof(NoPartitionDeclared))]
  public async Task ACreationDeclaringNoPartitionUsesTheDefaultOne(string[] declared)
  {
    var partitionTable = new Mock<IPartitionTable>();
    partitionTable.Setup(table => table.ArePartitionsExistingAsync(It.IsAny<IEnumerable<string>>(),
                                                                   It.IsAny<CancellationToken>()))
                  .ReturnsAsync(true);

    var                  sessionTable = new Mock<ISessionTable>();
    IEnumerable<string>? stored       = null;
    sessionTable.Setup(table => table.SetSessionDataAsync(It.IsAny<IEnumerable<string>>(),
                                                          It.IsAny<TaskOptions>(),
                                                          It.IsAny<string?>(),
                                                          It.IsAny<IEnumerable<string>>(),
                                                          It.IsAny<CancellationToken>()))
                .Callback((IEnumerable<string> partitions,
                           TaskOptions         _,
                           string?             _,
                           IEnumerable<string> _,
                           CancellationToken   _) => stored = partitions.ToList())
                .ReturnsAsync("session");

    await SessionLifeCycleHelper.CreateSession(sessionTable.Object,
                                               partitionTable.Object,
                                               declared.ToList(),
                                               new TaskOptions(new Dictionary<string, string>(),
                                                               TimeSpan.FromSeconds(1),
                                                               1,
                                                               1,
                                                               "",
                                                               "",
                                                               "",
                                                               "",
                                                               "",
                                                               ""),
                                               DefaultPartition)
                                .ConfigureAwait(false);

    Assert.That(stored,
                Is.EqualTo(new[]
                           {
                             DefaultPartition,
                           }));
  }

  private static Task<string> Create(string   optionsPartition,
                                     string?  owner,
                                     string[] declared)
  {
    var partitionTable = new Mock<IPartitionTable>();
    partitionTable.Setup(table => table.ArePartitionsExistingAsync(It.IsAny<IEnumerable<string>>(),
                                                                   It.IsAny<CancellationToken>()))
                  .ReturnsAsync(true);
    var sessionTable = new Mock<ISessionTable>();
    sessionTable.Setup(table => table.SetSessionDataAsync(It.IsAny<IEnumerable<string>>(),
                                                          It.IsAny<TaskOptions>(),
                                                          It.IsAny<string?>(),
                                                          It.IsAny<IEnumerable<string>>(),
                                                          It.IsAny<CancellationToken>()))
                .ReturnsAsync("session");

    return SessionLifeCycleHelper.CreateSession(sessionTable.Object,
                                                partitionTable.Object,
                                                declared.ToList(),
                                                new TaskOptions(new Dictionary<string, string>(),
                                                                TimeSpan.FromSeconds(1),
                                                                1,
                                                                1,
                                                                "",
                                                                "",
                                                                "",
                                                                "",
                                                                "",
                                                                "") with
                                                {
                                                  PartitionId = optionsPartition,
                                                },
                                                DefaultPartition,
                                                CancellationToken.None,
                                                owner,
                                                []);
  }

  [TestCase("other")]
  [TestCase("")]
  public void AnAuthorizedCreationRefusesDefaultTaskOptionsInAPartitionNotDeclared(string optionsPartition)
    => Assert.ThrowsAsync<PartitionNotInSessionException>(() => Create(optionsPartition,
                                                                       "user:alice",
                                                                       ["gpu"]));

  [Test]
  public async Task AnAuthorizedCreationAcceptsDefaultTaskOptionsInADeclaredPartition()
    => Assert.That(await Create("gpu",
                                "user:alice",
                                ["gpu"])
                     .ConfigureAwait(false),
                   Is.EqualTo("session"));

  [Test]
  public async Task ACreationWithoutAuthorizationKeepsDefaultTaskOptionsInAnyPartition()
    => Assert.That(await Create("other",
                                null,
                                ["gpu"])
                     .ConfigureAwait(false),
                   Is.EqualTo("session"));
}
