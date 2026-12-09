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

using ArmoniK.Core.Common.Auth.Authentication;
using ArmoniK.Core.Common.Testing;

using Microsoft.Extensions.DependencyInjection;

using NUnit.Framework;

namespace ArmoniK.Core.Adapters.Memory.Tests;

[TestFixture]
public class AuthenticationTableTests : AuthenticationTableTestBase
{
  private ServiceProvider? provider_;

  public override void TearDown()
  {
    provider_?.Dispose();
    RunTests = false;
  }

  public override void GetAuthSource()
  {
    provider_           = MemoryTablesProvider.Build();
    AuthenticationTable = provider_.GetRequiredService<IAuthenticationTable>();
    RunTests            = true;
  }

  [Test]
  public async Task StoredEntriesShouldNotShareStateWithCallers()
  {
    var table = new AuthenticationTable();
    await table.Init(default)
               .ConfigureAwait(false);

    var role = new RoleData(1,
                            "role",
                            ["permission"]);
    var user = new UserData(1,
                            "user",
                            [1]);
    table.AddRoles([role]);
    table.AddUsers([user]);

    // Mutating the written values does not change the stored ones
    role.Permissions[0] = "mutated";
    user.Roles[0]       = 2;

    var identity = await table.GetIdentityFromUserAsync(1,
                                                        null)
                              .ConfigureAwait(false);

    Assert.Multiple(() =>
                    {
                      Assert.That(identity!.Roles,
                                  Is.EqualTo(new[]
                                             {
                                               "role",
                                             }));
                      Assert.That(identity.Permissions,
                                  Is.EqualTo(new[]
                                             {
                                               "permission",
                                             }));
                    });
  }
}
