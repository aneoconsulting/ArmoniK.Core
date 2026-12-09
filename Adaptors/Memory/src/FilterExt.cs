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
using System.Linq.Expressions;
using System.Reflection;

namespace ArmoniK.Core.Adapters.Memory;

/// <summary>
///   Compiles filters so that they evaluate documents with missing fields as a database does
/// </summary>
internal static class FilterExt
{
  private static readonly MethodInfo GetOrNullMethod = typeof(FilterExt).GetMethod(nameof(GetOrNull),
                                                                                   BindingFlags.NonPublic | BindingFlags.Static)!;

  /// <summary>
  ///   Compile a filter, reading a missing dictionary entry as null instead of throwing
  /// </summary>
  /// <remarks>
  ///   <para>
  ///     A filter on a generic task option reads <c>Options.Options[key]</c>, which throws for a task without this key.
  ///     MongoDB treats the missing field as null instead: equality and the string operators do not match, and their
  ///     negations match. This method follows MongoDB. The PostgreSQL adapter differs on the negations: they compare with
  ///     SQL NULL, so they do not match either.
  ///   </para>
  ///   <para>
  ///     The filter is rewritten so that reading a <c>string</c> entry of a dictionary returns null when the key is missing,
  ///     and so that a <c>bool</c> method of a null string (such as <see cref="string.Contains(string)" />) returns false.
  ///   </para>
  /// </remarks>
  /// <typeparam name="T">Type of the filtered values</typeparam>
  /// <param name="filter">Filter to compile</param>
  /// <returns>
  ///   The compiled filter
  /// </returns>
  public static Func<T, bool> CompileFilter<T>(this Expression<Func<T, bool>> filter)
    => ((Expression<Func<T, bool>>)new MissingAsNullVisitor().Visit(filter)).Compile();

  private static string? GetOrNull(IDictionary<string, string> dictionary,
                                   string                      key)
    => dictionary.TryGetValue(key,
                              out var value)
         ? value
         : null;

  private sealed class MissingAsNullVisitor : ExpressionVisitor
  {
    protected override Expression VisitMethodCall(MethodCallExpression node)
    {
      var visited = (MethodCallExpression)base.VisitMethodCall(node);

      // dictionary[key] on a dictionary of strings: null when the key is missing
      if (visited is
          {
            Method.Name    : "get_Item",
            Object         : not null,
            Arguments.Count: 1,
          } && visited.Type == typeof(string) && visited.Arguments[0].Type == typeof(string) &&
          typeof(IDictionary<string, string>).IsAssignableFrom(visited.Object.Type))
      {
        return Expression.Call(GetOrNullMethod,
                               Expression.Convert(visited.Object,
                                                  typeof(IDictionary<string, string>)),
                               visited.Arguments[0]);
      }

      // string.Contains, StartsWith, EndsWith... on a null string: false
      if (visited.Object is not null && visited.Object.Type == typeof(string) && visited.Type == typeof(bool))
      {
        return Expression.AndAlso(Expression.NotEqual(visited.Object,
                                                      Expression.Constant(null,
                                                                          typeof(string))),
                                  visited);
      }

      return visited;
    }
  }
}
