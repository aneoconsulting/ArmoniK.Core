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

using ArmoniK.Core.Authorization;
using ArmoniK.Core.Common.Enforcement;
using ArmoniK.Core.Common.Storage;
using ArmoniK.Core.Common.Testing;

using Microsoft.Extensions.Logging;

using NUnit.Framework;

using TaskOptions = ArmoniK.Core.Base.DataStructures.TaskOptions;

namespace ArmoniK.Core.Common.Tests.Enforcement;

[TestFixture(TestOf = typeof(SessionDataFields))]
public class SessionDataFieldsTest
{
  private static SessionData Session(string?  owner,
                                     string[] principals)
    => new("session",
           SessionStatus.Running,
           ["part"],
           new TaskOptions())
       {
         Owner        = owner,
         CreatedUnder = principals,
         SharedWith   = principals,
         DelegatedTo  = principals,
       };

  private static (SessionFacts Facts, List<string> Warnings) Facts(SessionData session)
  {
    var warnings = new List<string>();
    using var factory = LoggerFactory.Create(builder => builder.AddProvider(new ForwardingLoggerProvider((level,
                                                                                                          _,
                                                                                                          _,
                                                                                                          message,
                                                                                                          _,
                                                                                                          _) =>
                                                                                                         {
                                                                                                           if (level == LogLevel.Warning)
                                                                                                           {
                                                                                                             warnings.Add(message);
                                                                                                           }
                                                                                                         })));
    return (SessionDataFields.Facts(session,
                                    factory.CreateLogger("test")), warnings);
  }

  [Test]
  public void ValidValuesAreReadAsPrincipals()
  {
    var (facts, warnings) = Facts(Session("cn:alice",
                                          ["role:team", "*"]));

    Assert.That(facts.Owner,
                Is.EqualTo(Principal.Parse("cn:alice")));
    Assert.That(facts.CreatedUnder,
                Is.EqualTo(new[]
                           {
                             Principal.Parse("role:team"),
                             Principal.Everyone,
                           }));
    Assert.That(facts.SharedWith,
                Is.EqualTo(facts.CreatedUnder));
    Assert.That(facts.DelegatedTo,
                Is.EqualTo(facts.CreatedUnder));
    Assert.That(warnings,
                Is.Empty);
  }

  [Test]
  public void AnInvalidValueIsIgnoredWithAWarning()
  {
    var (facts, warnings) = Facts(Session("alice",
                                          ["role:team", "team", "role: team"]));

    Assert.That(facts.Owner,
                Is.Null);
    Assert.That(facts.CreatedUnder,
                Is.EqualTo(new[]
                           {
                             Principal.Parse("role:team"),
                           }));
    Assert.That(facts.SharedWith,
                Is.EqualTo(facts.CreatedUnder));
    Assert.That(facts.DelegatedTo,
                Is.EqualTo(facts.CreatedUnder));
    // The owner, then two values in each of the three lists
    Assert.That(warnings,
                Has.Count.EqualTo(7));
    Assert.That(warnings,
                Has.Some.Contains("alice")
                   .And.Contains(nameof(SessionData.Owner)));
  }

  [Test]
  public void ASessionWithoutOwnerHasNoOwnerAndNoWarning()
  {
    var (facts, warnings) = Facts(Session(null,
                                          []));

    Assert.That(facts.Owner,
                Is.Null);
    Assert.That(warnings,
                Is.Empty);
  }
}
