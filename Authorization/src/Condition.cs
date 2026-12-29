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
using System.Diagnostics;
using System.Linq;
using System.Linq.Expressions;

namespace ArmoniK.Core.Authorization;

/// <summary>
///   Facts about the session a request resolves to, as read by a condition
/// </summary>
/// <param name="Owner">Principal recorded as owner, null when none was recorded</param>
/// <param name="CreatedUnder">Principals whose grants permitted the creation of the session</param>
/// <param name="SharedWith">Principals the session is shared with</param>
/// <param name="DelegatedTo">Principals the session is delegated to</param>
public sealed record SessionFacts(Principal?                     Owner,
                                  IReadOnlyCollection<Principal> CreatedUnder,
                                  IReadOnlyCollection<Principal> SharedWith,
                                  IReadOnlyCollection<Principal> DelegatedTo);

/// <summary>
///   Facts about the request, as read by a condition
/// </summary>
/// <param name="Caller">Principal of whoever makes the request</param>
/// <param name="Partition">Partition the request puts in play, null when it puts none</param>
public sealed record RequestFacts(Principal Caller,
                                  string?   Partition);

/// <summary>
///   What a condition reads: a field of the session, or a fact of the request or of the grant
/// </summary>
public enum Field
{
  /// <summary><c>session.owner</c>, a principal</summary>
  SessionOwner,

  /// <summary><c>session.createdUnder</c>, a list of principals</summary>
  SessionCreatedUnder,

  /// <summary><c>session.sharedWith</c>, a list of principals</summary>
  SessionSharedWith,

  /// <summary><c>session.delegatedTo</c>, a list of principals</summary>
  SessionDelegatedTo,

  /// <summary><c>request.caller</c>, a principal</summary>
  RequestCaller,

  /// <summary><c>request.partition</c>, a partition</summary>
  RequestPartition,

  /// <summary><c>grant.principal</c>, a principal</summary>
  GrantPrincipal,
}

/// <summary>
///   The type of an operand
/// </summary>
public enum OperandType
{
  /// <summary>A principal, compared with <c>==</c> or tested with <c>in</c></summary>
  Principal,

  /// <summary>A partition name, compared with <c>==</c></summary>
  Partition,

  /// <summary>A list of principals, on the right of <c>in</c></summary>
  Principals,
}

/// <summary>
///   The comparison of a term
/// </summary>
public enum Comparison
{
  /// <summary><c>==</c>: two values of the same type are equal</summary>
  Equal,

  /// <summary><c>in</c>: a principal belongs to a list of principals</summary>
  In,
}

/// <summary>
///   What an operand of a form is: a field, or a quoted value of a type
/// </summary>
/// <param name="Field">The field, null for a quoted value</param>
/// <param name="Type">The type of the operand</param>
public sealed record Slot(Field?      Field,
                          OperandType Type)
{
  /// <summary>
  ///   Render the slot: the field, or a quoted placeholder naming the type of the value, <c>"P"</c> for a principal
  ///   and <c>"Q"</c> for a partition
  /// </summary>
  /// <returns>The text of the slot</returns>
  public override string ToString()
    => (Field, Type) switch
       {
         ({
          } field, _) => FieldOperand.Names[field],
         (null, OperandType.Partition) => "\"Q\"",
         _                             => "\"P\"",
       };
}

/// <summary>
///   A form of the access model: the shape of a term
/// </summary>
/// <param name="Left">The left operand</param>
/// <param name="Comparison">The comparison</param>
/// <param name="Right">The right operand</param>
public sealed record Form(Slot       Left,
                          Comparison Comparison,
                          Slot       Right)
{
  /// <inheritdoc />
  public override string ToString()
    => $"{Left} {Term.Symbol(Comparison)} {Right}";
}

/// <summary>
///   An operand of a term: a field, a principal or a partition
/// </summary>
public abstract record Operand
{
  private protected Operand()
  {
  }

  /// <summary>What the operand is, as matched against the forms</summary>
  public abstract Slot Slot { get; }

  /// <summary>The type of the operand</summary>
  public OperandType Type
    => Slot.Type;

  /// <summary>
  ///   Render the operand
  /// </summary>
  /// <param name="withLiterals">Whether quoted values are written, or replaced by <c>"?"</c></param>
  /// <returns>The text of the operand</returns>
  public abstract string Render(bool withLiterals);

  /// <inheritdoc />
  public sealed override string ToString()
    => Render(true);

  private protected static string Quote(string value,
                                        bool   withLiterals)
    => withLiterals
         ? $"\"{value}\""
         : "\"?\"";
}

/// <summary>
///   An operand reading a field
/// </summary>
/// <param name="Field">The field read</param>
public sealed record FieldOperand(Field Field) : Operand
{
  /// <summary>The name of each field, as written in a condition</summary>
  public static IReadOnlyDictionary<Field, string> Names { get; } = new Dictionary<Field, string>
                                                                    {
                                                                      [Field.SessionOwner]        = "session.owner",
                                                                      [Field.SessionCreatedUnder] = "session.createdUnder",
                                                                      [Field.SessionSharedWith]   = "session.sharedWith",
                                                                      [Field.SessionDelegatedTo]  = "session.delegatedTo",
                                                                      [Field.RequestCaller]       = "request.caller",
                                                                      [Field.RequestPartition]    = "request.partition",
                                                                      [Field.GrantPrincipal]      = "grant.principal",
                                                                    };

  /// <inheritdoc />
  public override Slot Slot
    => new(Field,
           Field switch
           {
             Field.SessionCreatedUnder or Field.SessionSharedWith or Field.SessionDelegatedTo => OperandType.Principals,
             Field.RequestPartition                                                           => OperandType.Partition,
             _                                                                                => OperandType.Principal,
           });

  /// <summary>Whether the field is one of the session</summary>
  public bool IsSessionField
    => Field is Field.SessionOwner or Field.SessionCreatedUnder or Field.SessionSharedWith or Field.SessionDelegatedTo;

  /// <inheritdoc />
  public override string Render(bool withLiterals)
    => Names[Field];
}

/// <summary>
///   A principal written in a condition
/// </summary>
/// <param name="Principal">The principal, normalized</param>
public sealed record PrincipalOperand(Principal Principal) : Operand
{
  /// <inheritdoc />
  public override Slot Slot
    => new(null,
           OperandType.Principal);

  /// <inheritdoc />
  public override string Render(bool withLiterals)
    => Quote(Principal.Value,
             withLiterals);
}

/// <summary>
///   A partition written in a condition
/// </summary>
/// <param name="Name">The name of the partition, as written</param>
public sealed record PartitionOperand(string Name) : Operand
{
  /// <inheritdoc />
  public override Slot Slot
    => new(null,
           OperandType.Partition);

  /// <inheritdoc />
  public override string Render(bool withLiterals)
    => Quote(Name,
             withLiterals);
}

/// <summary>
///   One term of a condition: two operands and a comparison. Only the forms of the access model can be built, listed
///   by <see cref="Forms" />
/// </summary>
public sealed record Term
{
  private Term(Operand    left,
               Comparison comparison,
               Operand    right)
  {
    Left       = left;
    Comparison = comparison;
    Right      = right;
  }

  /// <summary>The forms of the access model</summary>
  public static IReadOnlyList<Form> Forms { get; } =
  [
    new(Read(Field.SessionOwner),
        Comparison.Equal,
        Read(Field.RequestCaller)),
    new(new Slot(null,
                 OperandType.Principal),
        Comparison.In,
        Read(Field.SessionCreatedUnder)),
    new(Read(Field.GrantPrincipal),
        Comparison.In,
        Read(Field.SessionCreatedUnder)),
    new(Read(Field.RequestCaller),
        Comparison.In,
        Read(Field.SessionSharedWith)),
    new(Read(Field.GrantPrincipal),
        Comparison.In,
        Read(Field.SessionSharedWith)),
    new(Read(Field.RequestCaller),
        Comparison.In,
        Read(Field.SessionDelegatedTo)),
    new(Read(Field.GrantPrincipal),
        Comparison.In,
        Read(Field.SessionDelegatedTo)),
    new(Read(Field.RequestPartition),
        Comparison.Equal,
        new Slot(null,
                 OperandType.Partition)),
  ];

  /// <summary>The left operand</summary>
  public Operand Left { get; }

  /// <summary>The comparison</summary>
  public Comparison Comparison { get; }

  /// <summary>The right operand</summary>
  public Operand Right { get; }

  /// <summary>The form of the term</summary>
  public Form Form
    => new(Left.Slot,
           Comparison,
           Right.Slot);

  /// <summary>The operands, left then right</summary>
  public IEnumerable<Operand> Operands
    => [Left, Right];

  /// <summary>Whether the term reads the session</summary>
  public bool ReadsSession
    => Operands.Any(operand => operand is FieldOperand
                                          {
                                            IsSessionField: true,
                                          });

  /// <summary>Whether the term reads the partition of the request</summary>
  public bool ReadsPartition
    => Reads(Field.RequestPartition);

  /// <summary>
  ///   Build a term, when it has one of the forms of the access model
  /// </summary>
  /// <param name="left">The left operand</param>
  /// <param name="comparison">The comparison</param>
  /// <param name="right">The right operand</param>
  /// <returns>The term, null when it has none of the forms of <see cref="Forms" /></returns>
  internal static Term? Create(Operand    left,
                               Comparison comparison,
                               Operand    right)
  {
    var term = new Term(left,
                        comparison,
                        right);
    return Forms.Contains(term.Form)
             ? term
             : null;
  }

  /// <summary>The symbol of a comparison, as written in a condition</summary>
  /// <param name="comparison">The comparison</param>
  /// <returns><c>==</c> or <c>in</c></returns>
  public static string Symbol(Comparison comparison)
    => comparison == Comparison.Equal
         ? "=="
         : "in";

  /// <summary>Whether the term reads a field</summary>
  /// <param name="field">The field</param>
  /// <returns>Whether one of the operands is <paramref name="field" /></returns>
  public bool Reads(Field field)
    => Operands.Any(operand => operand is FieldOperand reading && reading.Field == field);

  /// <summary>
  ///   Evaluate the term
  /// </summary>
  /// <param name="session">The session, null when the request resolves to none</param>
  /// <param name="request">The request</param>
  /// <param name="grantPrincipal">The principal of the grant being evaluated</param>
  /// <returns>
  ///   Whether the term holds; a term reading a value that is absent, such as the owner of a session recorded without
  ///   one, does not hold
  /// </returns>
  public bool Eval(SessionFacts? session,
                   RequestFacts  request,
                   Principal     grantPrincipal)
  {
    var left = ValueOf(Left,
                       session,
                       request,
                       grantPrincipal);
    return left is not null && Comparison switch
                               {
                                 Comparison.Equal => string.Equals(left,
                                                                   ValueOf(Right,
                                                                           session,
                                                                           request,
                                                                           grantPrincipal),
                                                                   StringComparison.Ordinal),
                                 Comparison.In => PrincipalsOf(Right,
                                                               session)
                                                    ?.Any(principal => string.Equals(principal.Value,
                                                                                     left,
                                                                                     StringComparison.Ordinal)) ?? false,
                                 _ => throw new UnreachableException($"Unknown comparison {Comparison}"),
                               };
  }

  /// <summary>
  ///   Render the term
  /// </summary>
  /// <param name="withLiterals">Whether quoted values are written, or replaced by <c>"?"</c></param>
  /// <returns>The canonical text of the term</returns>
  public string Render(bool withLiterals)
    => $"{Left.Render(withLiterals)} {Symbol(Comparison)} {Right.Render(withLiterals)}";

  /// <summary>
  ///   Build the expression over a stored session that holds when the term holds on it, for
  ///   <see cref="SessionPredicate" />
  /// </summary>
  /// <param name="fields">Where the session fields live</param>
  /// <param name="session">The parameter standing for the stored session</param>
  /// <param name="caller">Value of the principal of the caller</param>
  /// <param name="grantPrincipal">Value of the principal of the grant being evaluated</param>
  /// <typeparam name="TSession">The stored session type</typeparam>
  /// <returns>The boolean expression; a term reading the partition of the request holds on no session</returns>
  internal Expression SessionExpression<TSession>(SessionFields<TSession> fields,
                                                  ParameterExpression     session,
                                                  string                  caller,
                                                  string                  grantPrincipal)
  {
    // In every form reading the session, the session field is on the right of 'in' or on the left of '=='
    if (Right is FieldOperand
                 {
                   IsSessionField: true,
                 } list)
    {
      return SessionPredicate.Contains(ListSelector(fields,
                                                    list.Field),
                                       session,
                                       StoredValueOf(Left,
                                                     caller,
                                                     grantPrincipal));
    }

    if (Left is FieldOperand
                {
                  Field: Field.SessionOwner,
                })
    {
      return SessionPredicate.Equal(fields.Owner,
                                    session,
                                    StoredValueOf(Right,
                                                  caller,
                                                  grantPrincipal));
    }

    if (ReadsPartition)
    {
      // The partition of the request is not stored with the session
      return Expression.Constant(false);
    }

    // A form added without its translation must not silently hide sessions from the listings
    throw new UnreachableException($"'{Form}' has no translation to a session predicate");
  }

  /// <inheritdoc />
  public override string ToString()
    => Render(true);

  private static Slot Read(Field field)
    => new FieldOperand(field).Slot;

  // The value of a principal or a partition, null when absent
  private static string? ValueOf(Operand       operand,
                                 SessionFacts? session,
                                 RequestFacts  request,
                                 Principal     grantPrincipal)
    => operand switch
       {
         PrincipalOperand principal => principal.Principal.Value,
         PartitionOperand partition => partition.Name,
         FieldOperand field => field.Field switch
                               {
                                 Field.SessionOwner     => session?.Owner?.Value,
                                 Field.RequestCaller    => request.Caller.Value,
                                 Field.RequestPartition => request.Partition,
                                 Field.GrantPrincipal   => grantPrincipal.Value,
                                 _                      => throw NotOfType(operand),
                               },
         _ => throw NotOfType(operand),
       };

  // A list of principals, null when the request resolves to no session
  private static IReadOnlyCollection<Principal>? PrincipalsOf(Operand       operand,
                                                              SessionFacts? session)
    => (operand as FieldOperand)?.Field switch
       {
         Field.SessionCreatedUnder => session?.CreatedUnder,
         Field.SessionSharedWith   => session?.SharedWith,
         Field.SessionDelegatedTo  => session?.DelegatedTo,
         _                         => throw NotOfType(operand),
       };

  // The value a stored session is compared with: a principal written in the condition, or that of the caller or of the grant
  private static string StoredValueOf(Operand operand,
                                      string  caller,
                                      string  grantPrincipal)
    => operand switch
       {
         PrincipalOperand principal => principal.Principal.Value,
         FieldOperand
         {
           Field: Field.RequestCaller,
         } => caller,
         FieldOperand
         {
           Field: Field.GrantPrincipal,
         } => grantPrincipal,
         _ => throw NotOfType(operand),
       };

  private static Expression<Func<TSession, IEnumerable<string>>> ListSelector<TSession>(SessionFields<TSession> fields,
                                                                                        Field                   field)
    => field switch
       {
         Field.SessionCreatedUnder => fields.CreatedUnder,
         Field.SessionSharedWith   => fields.SharedWith,
         Field.SessionDelegatedTo  => fields.DelegatedTo,
         _                         => throw new UnreachableException($"{field} is not a list of the session"),
       };

  // Unreachable for a term built by Create: every form gives each operand the type its position reads
  private static UnreachableException NotOfType(Operand operand)
    => new($"{operand} is not of the type its position in the term reads");
}

/// <summary>
///   A condition: terms joined by <c>&amp;&amp;</c>, all of which must hold. Without terms, it always holds
/// </summary>
public sealed class Condition : IEquatable<Condition>
{
  internal Condition(IReadOnlyList<Term> terms)
    => Terms = terms;

  /// <summary>The condition without terms, which always holds: that of a grant written without condition</summary>
  public static Condition Always { get; } = new([]);

  /// <summary>The terms, in the order they were written</summary>
  public IReadOnlyList<Term> Terms { get; }

  /// <summary>Whether the condition has no term, and thus always holds</summary>
  public bool IsAlways
    => Terms.Count == 0;

  /// <summary>Whether a term reads the session</summary>
  public bool ReadsSession
    => Terms.Any(term => term.ReadsSession);

  /// <summary>Whether a term reads the partition of the request</summary>
  public bool ReadsPartition
    => Terms.Any(term => term.ReadsPartition);

  /// <summary>The partitions written in the terms reading the partition of the request</summary>
  public IEnumerable<string> Partitions
    => Terms.SelectMany(term => term.Operands)
            .OfType<PartitionOperand>()
            .Select(partition => partition.Name);

  /// <inheritdoc />
  public bool Equals(Condition? other)
    => other is not null && Terms.SequenceEqual(other.Terms);

  /// <summary>
  ///   Parse a condition
  /// </summary>
  /// <param name="text">The text of the condition</param>
  /// <returns>The condition</returns>
  /// <exception cref="InvalidConditionException">The text does not belong to the grammar</exception>
  public static Condition Parse(string text)
    => ConditionParser.Parse(text);

  /// <summary>
  ///   Evaluate the condition
  /// </summary>
  /// <param name="session">The session, null when the request resolves to none</param>
  /// <param name="request">The request</param>
  /// <param name="grantPrincipal">The principal of the grant being evaluated</param>
  /// <returns>Whether every term holds</returns>
  public bool Eval(SessionFacts? session,
                   RequestFacts  request,
                   Principal     grantPrincipal)
    => Terms.All(term => term.Eval(session,
                                   request,
                                   grantPrincipal));

  /// <summary>
  ///   Render the condition
  /// </summary>
  /// <param name="withLiterals">Whether literals are written, or replaced by <c>"?"</c></param>
  /// <returns>The canonical text of the condition</returns>
  public string Render(bool withLiterals)
    => string.Join(" && ",
                   Terms.Select(term => term.Render(withLiterals)));

  /// <inheritdoc />
  public override bool Equals(object? obj)
    => Equals(obj as Condition);

  /// <inheritdoc />
  public override int GetHashCode()
    => Terms.Aggregate(0,
                       HashCode.Combine);

  /// <inheritdoc />
  public override string ToString()
    => Render(true);
}
