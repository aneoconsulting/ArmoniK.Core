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

namespace ArmoniK.Core.Authorization;

/// <summary>
///   Strict parser of the condition grammar of the access model
/// </summary>
/// <remarks>
///   Only the eight forms of the access model are accepted, joined by <c>&amp;&amp;</c>. Types are checked and never
///   coerced: a comparison between a value and a list is refused rather than evaluated to false. Literals are
///   double quoted, cannot be empty and cannot contain a double quote, a backslash or a control character.
/// </remarks>
internal static class ConditionParser
{
  private static readonly Dictionary<string, Field> Fields = FieldOperand.Names.ToDictionary(name => name.Value,
                                                                                             name => name.Key);

  private static readonly string SupportedForms = string.Join(", ",
                                                              Term.Forms);

  public static Condition Parse(string text)
  {
    var tokens = Tokenize(text);

    if (tokens.Count == 0)
    {
      return Condition.Always;
    }

    var terms = new List<Term>();
    var i     = 0;

    while (true)
    {
      if (i + 3 > tokens.Count)
      {
        throw new InvalidConditionException($"Incomplete term at the end of '{text}'");
      }

      terms.Add(ParseTerm(tokens[i],
                          tokens[i + 1],
                          tokens[i + 2]));
      i += 3;

      if (i == tokens.Count)
      {
        break;
      }

      if (tokens[i].Kind != TokenKind.And)
      {
        throw new InvalidConditionException($"Expected '&&' after '{terms[^1]}', found '{tokens[i].Text}'");
      }

      i++;
    }

    return new Condition(terms);
  }

  private static Term ParseTerm(Token left,
                                Token op,
                                Token right)
  {
    if (op.Kind is not (TokenKind.Equal or TokenKind.In))
    {
      throw new InvalidConditionException($"Expected '==' or 'in' after '{left.Text}', found '{op.Text}'");
    }

    var text = $"{Display(left)} {op.Text} {Display(right)}";
    var comparison = op.Kind == TokenKind.Equal
                       ? Comparison.Equal
                       : Comparison.In;
    var leftField  = ParseField(left);
    var rightField = ParseField(right);

    // A quoted value takes the type the other operand gives it: that of the value it is compared with, or the type of
    // the elements of the list it is tested in
    var leftType = leftField?.Type ?? (comparison, rightField?.Type) switch
                                      {
                                        (Comparison.Equal, var type)            => type,
                                        (Comparison.In, OperandType.Principals) => OperandType.Principal,
                                        _                                       => null,
                                      };
    var rightType = rightField?.Type ?? (comparison == Comparison.Equal
                                           ? leftField?.Type
                                           : null);

    if (comparison == Comparison.Equal && (leftType == OperandType.Principals || rightType == OperandType.Principals))
    {
      throw new InvalidConditionException($"'{left.Text} == {right.Text}' compares a value with a list: use 'in' to test membership");
    }

    if (comparison == Comparison.In && (leftType == OperandType.Principals || rightType != OperandType.Principals))
    {
      throw new InvalidConditionException($"'{left.Text} in {right.Text}' needs a value on the left and a list on the right");
    }

    if (comparison == Comparison.Equal && leftType is
        {
        } l && rightType is
        {
        } r && l != r)
    {
      throw new InvalidConditionException($"'{text}' compares {Describe(l)} with {Describe(r)}");
    }

    if (comparison == Comparison.In && leftType is not (null or OperandType.Principal))
    {
      throw new InvalidConditionException($"'{text}' tests whether {Describe(leftType.Value)} is in a list of principals");
    }

    // Quoted on both sides, the values have no type and match no form
    if (leftType is null || rightType is null || !Term.Forms.Contains(new Form(new Slot(leftField?.Field,
                                                                                        leftType.Value),
                                                                               comparison,
                                                                               new Slot(rightField?.Field,
                                                                                        rightType.Value))))
    {
      throw new InvalidConditionException($"'{text}' is not a supported form; supported forms are: {SupportedForms}");
    }

    return Term.Create(leftField ?? Quoted(left,
                                           leftType.Value,
                                           text),
                       comparison,
                       rightField ?? Quoted(right,
                                            rightType.Value,
                                            text))!;
  }

  private static FieldOperand? ParseField(Token token)
    => token.Kind switch
       {
         TokenKind.String => null,
         TokenKind.Identifier => Fields.TryGetValue(token.Text,
                                                    out var field)
                                   ? new FieldOperand(field)
                                   : throw new InvalidConditionException($"Unknown attribute '{token.Text}'; known attributes are: {string.Join(", ", Fields.Keys)}"),
         _ => throw new InvalidConditionException($"Expected an attribute or a quoted value, found '{token.Text}'"),
       };

  // A principal is normalized, so that it compares as the stored ones; a partition is kept as written
  private static Operand Quoted(Token       token,
                                OperandType type,
                                string      text)
  {
    if (type == OperandType.Partition)
    {
      return new PartitionOperand(token.Text);
    }

    try
    {
      return new PrincipalOperand(Principal.Parse(token.Text));
    }
    catch (FormatException e)
    {
      throw new InvalidConditionException($"{text}: {e.Message}",
                                          e);
    }
  }

  private static string Describe(OperandType type)
    => type switch
       {
         OperandType.Principal  => "a principal",
         OperandType.Partition  => "a partition",
         OperandType.Principals => "a list of principals",
         _                      => throw new ArgumentOutOfRangeException(nameof(type)),
       };

  private static string Display(Token token)
    => token.Kind == TokenKind.String
         ? $"\"{token.Text}\""
         : token.Text;

  private static List<Token> Tokenize(string text)
  {
    var tokens = new List<Token>();
    var i      = 0;

    while (i < text.Length)
    {
      var c = text[i];

      if (c is ' ' or '\t' or '\n' or '\r')
      {
        i++;
        continue;
      }

      if (c == '"')
      {
        var end = text.IndexOf('"',
                               i + 1);
        if (end < 0)
        {
          throw new InvalidConditionException($"Unterminated quoted value in '{text}'");
        }

        var value = text[(i + 1)..end];
        if (value.Length == 0)
        {
          throw new InvalidConditionException("A quoted value cannot be empty");
        }

        if (value.Contains('\\'))
        {
          throw new InvalidConditionException($"The quoted value \"{value}\" contains a backslash");
        }

        // Spaces around the value would never match, and invisible characters would make the condition read otherwise
        // than it applies
        if (VisibleText.FindProblem(value) is
            {
            } problem)
        {
          throw new InvalidConditionException($"The quoted value \"{value}\" {problem}");
        }

        tokens.Add(new Token(TokenKind.String,
                             value));
        i = end + 1;
        continue;
      }

      if (c == '=' && i + 1 < text.Length && text[i + 1] == '=')
      {
        tokens.Add(new Token(TokenKind.Equal,
                             "=="));
        i += 2;
        continue;
      }

      if (c == '&' && i + 1 < text.Length && text[i + 1] == '&')
      {
        tokens.Add(new Token(TokenKind.And,
                             "&&"));
        i += 2;
        continue;
      }

      if (char.IsAsciiLetter(c))
      {
        var start = i;
        while (i < text.Length && (char.IsAsciiLetter(text[i]) || text[i] == '.'))
        {
          i++;
        }

        var word = text[start..i];
        tokens.Add(word == "in"
                     ? new Token(TokenKind.In,
                                 word)
                     : new Token(TokenKind.Identifier,
                                 word));
        continue;
      }

      throw new InvalidConditionException($"Unexpected '{c}' at position {i} in '{text}'; terms can only be joined with '&&'");
    }

    return tokens;
  }

  private enum TokenKind
  {
    Identifier,
    String,
    Equal,
    In,
    And,
  }

  private sealed record Token(TokenKind Kind,
                              string    Text);
}
