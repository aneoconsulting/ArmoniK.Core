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

using NUnit.Framework;

namespace ArmoniK.Core.Authorization.Tests;

[TestFixture(TestOf = typeof(Condition))]
public class ConditionTests
{
  private sealed record StoredSession(string?      Owner,
                                      List<string> CreatedUnder,
                                      List<string> SharedWith,
                                      List<string> DelegatedTo);

  private static readonly SessionFields<StoredSession> Fields = new(session => session.Owner,
                                                                    session => session.CreatedUnder,
                                                                    session => session.SharedWith,
                                                                    session => session.DelegatedTo);

  private const string Literal = "role:other-team";

  private static readonly Principal Caller         = Principal.Parse("oid:alice");
  private static readonly Principal GrantPrincipal = Principal.Parse("role:modelling-team");
  private static readonly Principal Bob            = Principal.Parse("oid:bob");

  [TestCase("session.owner == request.caller",
            "session.owner == request.caller")]
  [TestCase("\"role:team\" in session.createdUnder",
            "\"P\" in session.createdUnder")]
  [TestCase("grant.principal in session.createdUnder",
            "grant.principal in session.createdUnder")]
  [TestCase("request.caller in session.sharedWith",
            "request.caller in session.sharedWith")]
  [TestCase("grant.principal in session.sharedWith",
            "grant.principal in session.sharedWith")]
  [TestCase("request.caller in session.delegatedTo",
            "request.caller in session.delegatedTo")]
  [TestCase("grant.principal in session.delegatedTo",
            "grant.principal in session.delegatedTo")]
  [TestCase("request.partition == \"research\"",
            "request.partition == \"Q\"")]
  public void EachFormParses(string text,
                             string form)
  {
    var condition = Condition.Parse(text);

    Assert.That(condition.Terms,
                Has.Count.EqualTo(1));
    Assert.That(condition.Terms[0]
                         .Form.ToString(),
                Is.EqualTo(form));
    Assert.That(condition.ToString(),
                Is.EqualTo(text));
  }

  [Test]
  public void TheFormsAreThoseOfTheAccessModel()
    => Assert.That(Term.Forms.Select(form => form.ToString()),
                   Is.EqualTo(new[]
                              {
                                "session.owner == request.caller",
                                "\"P\" in session.createdUnder",
                                "grant.principal in session.createdUnder",
                                "request.caller in session.sharedWith",
                                "grant.principal in session.sharedWith",
                                "request.caller in session.delegatedTo",
                                "grant.principal in session.delegatedTo",
                                "request.partition == \"Q\"",
                              }));

  [TestCase("session.owner==request.caller&&grant.principal in session.createdUnder",
            "session.owner == request.caller && grant.principal in session.createdUnder")]
  [TestCase("  request.partition   ==\t\"q\"  ",
            "request.partition == \"q\"")]
  public void WhitespaceIsNotSignificant(string text,
                                         string canonical)
    => Assert.That(Condition.Parse(text)
                            .ToString(),
                   Is.EqualTo(canonical));

  [TestCase("request.caller == session.owner",
            "not a supported form")]
  [TestCase("session.owner == \"oid:alice\"",
            "not a supported form")]
  [TestCase("\"a\" == \"a\"",
            "not a supported form")]
  [TestCase("request.caller in session.createdUnder",
            "not a supported form")]
  [TestCase("\"role:team\" in session.sharedWith",
            "not a supported form")]
  [TestCase("session.createdUnder == request.caller",
            "use 'in'")]
  [TestCase("request.caller in session.owner",
            "list on the right")]
  [TestCase("session.sharedWith in session.createdUnder",
            "value on the left")]
  [TestCase("request.partition == \"a\" || request.partition == \"b\"",
            "Unexpected '|'")]
  [TestCase("!(session.owner == request.caller)",
            "Unexpected '!'")]
  [TestCase("(session.owner == request.caller)",
            "Unexpected '('")]
  [TestCase("session.owner == request.caller &&",
            "Incomplete term")]
  [TestCase("session.owner == request.caller session.owner == request.caller",
            "Expected '&&'")]
  [TestCase("session.id == \"s\"",
            "Unknown attribute 'session.id'")]
  [TestCase("request.partition = \"q\"",
            "Unexpected '='")]
  [TestCase("request.partition == \"\"",
            "cannot be empty")]
  [TestCase("request.partition == \"q",
            "Unterminated")]
  [TestCase("request.partition == \"a\\\"",
            "backslash")]
  [TestCase("request.partition == \"a\tb\"",
            "control character")]
  [TestCase("request.partition == \" q\"",
            "starts or ends with a space")]
  [TestCase("request.partition == \"q \"",
            "starts or ends with a space")]
  [TestCase("request.partition == \"q\u200Bq\"",
            "invisible character")]
  [TestCase("request.partition == 'q'",
            "Unexpected '''")]
  [TestCase("request.partition in session.createdUnder",
            "tests whether a partition is in a list of principals")]
  [TestCase("request.partition == request.caller",
            "compares a partition with a principal")]
  [TestCase("session.owner == request.partition",
            "compares a principal with a partition")]
  [TestCase("request.caller in \"role:team\"",
            "list on the right")]
  public void TextsOutsideTheGrammarAreRefused(string text,
                                               string message)
    => Assert.That(() => Condition.Parse(text),
                   Throws.InstanceOf<InvalidConditionException>()
                         .With.Message.Contains(message));

  [TestCase("")]
  [TestCase("   ")]
  public void AnEmptyConditionAlwaysHolds(string text)
  {
    var condition = Condition.Parse(text);

    Assert.That(condition.IsAlways,
                Is.True);
    Assert.That(condition.Eval(null,
                               new RequestFacts(Principal.Parse("oid:x"),
                                                null),
                               Principal.Parse("role:a")),
                Is.True);
  }

  private static IEnumerable<TestCaseData> InvisibleLiterals()
    => GrantValidatorTests.InvisibleNames.Select(name => new TestCaseData($"request.partition == \"{name.Text}\"").SetArgDisplayNames(name.Name));

  private static IEnumerable<TestCaseData> VisibleLiterals()
    => GrantValidatorTests.VisibleNames.Select(name => new TestCaseData($"\"role:{name.Text}\" in session.createdUnder").SetArgDisplayNames(name.Name));

  [TestCaseSource(nameof(InvisibleLiterals))]
  public void ALiteralWithAnInvisibleCharacterIsRefused(string text)
    => Assert.That(() => Condition.Parse(text),
                   Throws.InstanceOf<InvalidConditionException>());

  [TestCase("\"modelling-team\" in session.createdUnder")]
  [TestCase("\"role: team\" in session.createdUnder")]
  public void ALiteralThatIsNotAPrincipalIsRefused(string text)
    => Assert.That(() => Condition.Parse(text),
                   Throws.InstanceOf<InvalidConditionException>()
                         .With.InnerException.InstanceOf<FormatException>());

  [TestCaseSource(nameof(VisibleLiterals))]
  public void ALiteralThatReadsAsItComparesIsAccepted(string text)
    => Assert.That(() => Condition.Parse(text),
                   Throws.Nothing);

  [Test]
  public void RenderingWithoutLiteralsHidesThem()
    => Assert.That(Condition.Parse("\"role:x\" in session.createdUnder && session.owner == request.caller")
                            .Render(false),
                   Is.EqualTo("\"?\" in session.createdUnder && session.owner == request.caller"));

  [Test]
  public void ParsingTheRenderingGivesTheSameCondition()
  {
    foreach (var condition in Conjunctions(3))
    {
      Assert.That(Condition.Parse(condition.ToString()),
                  Is.EqualTo(condition),
                  condition.ToString());
    }
  }

  [Test]
  public void ATermReadingThePartitionHoldsOnNoSession()
  {
    var condition = Condition.Parse("request.partition == \"q\"");

    Assert.That(condition.Eval(null,
                               new RequestFacts(Caller,
                                                "q"),
                               GrantPrincipal),
                Is.True);
    Assert.That(condition.Eval(null,
                               new RequestFacts(Caller,
                                                null),
                               GrantPrincipal),
                Is.False);
    Assert.That(SessionPredicate.FromCondition(condition,
                                               Fields,
                                               Caller,
                                               GrantPrincipal)
                                .Compile()(new StoredSession(Caller.Value,
                                                             [],
                                                             [],
                                                             [])),
                Is.False);
  }

  [Test]
  public void ATermReadingTheSessionDoesNotHoldWithoutSession()
  {
    foreach (var text in new[]
                         {
                           "session.owner == request.caller",
                           $"\"{Literal}\" in session.createdUnder",
                           "grant.principal in session.createdUnder",
                           "request.caller in session.sharedWith",
                           "request.caller in session.delegatedTo",
                           "grant.principal in session.sharedWith",
                           "grant.principal in session.delegatedTo",
                         })
    {
      Assert.That(Condition.Parse(text)
                           .Eval(null,
                                 new RequestFacts(Caller,
                                                  "q"),
                                 GrantPrincipal),
                  Is.False,
                  text);
    }
  }

  [Test]
  public void OnlyTheFormsOfTheAccessModelCanBeBuilt()
  {
    Assert.That(Term.Create(new FieldOperand(Field.SessionOwner),
                            Comparison.Equal,
                            new FieldOperand(Field.RequestCaller)),
                Is.Not.Null);
    Assert.That(Term.Create(new FieldOperand(Field.RequestCaller),
                            Comparison.In,
                            new FieldOperand(Field.SessionCreatedUnder)),
                Is.Null);
    Assert.That(Term.Create(new FieldOperand(Field.RequestCaller),
                            Comparison.Equal,
                            new FieldOperand(Field.SessionOwner)),
                Is.Null);
    Assert.That(Term.Create(new PrincipalOperand(Principal.Parse("role:team")),
                            Comparison.Equal,
                            new PrincipalOperand(Principal.Parse("role:team"))),
                Is.Null);
    Assert.That(Term.Create(new FieldOperand(Field.RequestPartition),
                            Comparison.Equal,
                            new PrincipalOperand(Principal.Parse("role:team"))),
                Is.Null);
  }

  [Test]
  public void APrincipalLiteralIsNormalized()
  {
    var condition = Condition.Parse("\"role:e\u0301quipe\" in session.createdUnder");

    Assert.That(condition.Terms[0].Left,
                Is.EqualTo(new PrincipalOperand(Principal.Parse("role:\u00E9quipe"))));
    Assert.That(condition.Eval(new SessionFacts(null,
                                                [Principal.Parse("role:\u00E9quipe")],
                                                [],
                                                []),
                               new RequestFacts(Caller,
                                                null),
                               GrantPrincipal),
                Is.True);
  }

  [Test]
  public void APartitionLiteralIsNotNormalized()
    => Assert.That(Condition.Parse("request.partition == \"e\u0301\"")
                            .Terms[0].Right,
                   Is.EqualTo(new PartitionOperand("e\u0301")));

  [Test]
  public void ASessionWithoutOwnerIsOwnedByNobody()
    => Assert.That(Condition.Parse("session.owner == request.caller")
                            .Eval(new SessionFacts(null,
                                                   [],
                                                   [],
                                                   []),
                                  new RequestFacts(Caller,
                                                   null),
                                  GrantPrincipal),
                   Is.False);

  /// <summary>
  ///   <see cref="EvaluationAndPredicateAgreeOnEverySession" /> only checks the forms of <see cref="TermTexts" />: a
  ///   form missing there could be evaluated without being translated, and hide sessions from the listings
  /// </summary>
  [Test]
  public void EveryFormIsCheckedAgainstItsPredicate()
    => Assert.That(TermTexts.Select(text => Condition.Parse(text)
                                                     .Terms[0].Form),
                   Is.EquivalentTo(Term.Forms));

  /// <summary>
  ///   Every session term depends on one fact. Enumerating every assignment of the facts covers every session a
  ///   conjunction can meet, so agreement here means the evaluation and the listing predicate select the same
  ///   sessions.
  /// </summary>
  [Test]
  public void EvaluationAndPredicateAgreeOnEverySession()
  {
    var checkedPairs = 0;

    foreach (var condition in Conjunctions(3)
               .Where(c => !c.ReadsPartition))
    {
      var predicate = SessionPredicate.FromCondition(condition,
                                                     Fields,
                                                     Caller,
                                                     GrantPrincipal)
                                      .Compile();

      foreach (var (facts, stored) in Sessions())
      {
        Assert.That(predicate(stored),
                    Is.EqualTo(condition.Eval(facts,
                                              new RequestFacts(Caller,
                                                               null),
                                              GrantPrincipal)),
                    $"{condition} on {stored}");
        checkedPairs++;
      }
    }

    // 7 session terms, conjunctions of 1 to 3 distinct terms, 2^7 sessions
    Assert.That(checkedPairs,
                Is.EqualTo((7 + 21 + 35) * 128));
  }

  private static IEnumerable<(SessionFacts, StoredSession)> Sessions()
  {
    for (var mask = 0; mask < 128; mask++)
    {
      var owner = (mask & 1) != 0
                    ? Caller
                    : Bob;
      var createdUnder = new List<Principal>();
      if ((mask & 2) != 0)
      {
        createdUnder.Add(Principal.Parse(Literal));
      }

      if ((mask & 4) != 0)
      {
        createdUnder.Add(GrantPrincipal);
      }

      var sharedWith = new List<Principal>
                       {
                         Bob,
                       };
      if ((mask & 8) != 0)
      {
        sharedWith.Add(Caller);
      }

      if ((mask & 32) != 0)
      {
        sharedWith.Add(GrantPrincipal);
      }

      var delegatedTo = new List<Principal>();
      if ((mask & 16) != 0)
      {
        delegatedTo.Add(Caller);
      }

      if ((mask & 64) != 0)
      {
        delegatedTo.Add(GrantPrincipal);
      }

      yield return (new SessionFacts(owner,
                                     createdUnder,
                                     sharedWith,
                                     delegatedTo), new StoredSession(owner.Value,
                                                                     Values(createdUnder),
                                                                     Values(sharedWith),
                                                                     Values(delegatedTo)));
    }
  }

  private static List<string> Values(IEnumerable<Principal> principals)
    => principals.Select(principal => principal.Value)
                 .ToList();

  private static readonly string[] TermTexts =
  {
    "session.owner == request.caller",
    $"\"{Literal}\" in session.createdUnder",
    "grant.principal in session.createdUnder",
    "request.caller in session.sharedWith",
    "request.caller in session.delegatedTo",
    "grant.principal in session.sharedWith",
    "grant.principal in session.delegatedTo",
    "request.partition == \"q\"",
  };

  private static IEnumerable<Condition> Conjunctions(int maxTerms)
  {
    IEnumerable<IEnumerable<int>> Combinations(int start,
                                               int size)
      => size == 0
           ? new[]
             {
               Enumerable.Empty<int>(),
             }
           : Enumerable.Range(start,
                              TermTexts.Length - start)
                       .SelectMany(i => Combinations(i    + 1,
                                                     size - 1)
                                     .Select(rest => rest.Prepend(i)));

    return Enumerable.Range(1,
                            maxTerms)
                     .SelectMany(size => Combinations(0,
                                                      size))
                     .Select(indices => Condition.Parse(string.Join(" && ",
                                                                    indices.Select(i => TermTexts[i]))));
  }
}
