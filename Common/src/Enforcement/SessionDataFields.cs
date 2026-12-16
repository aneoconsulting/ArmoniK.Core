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

using ArmoniK.Core.Authorization;
using ArmoniK.Core.Common.Storage;

using Microsoft.Extensions.Logging;

namespace ArmoniK.Core.Common.Enforcement;

/// <summary>
///   Where the session fields read by conditions live in <see cref="SessionData" />
/// </summary>
public static class SessionDataFields
{
  /// <summary>
  ///   Selectors of the session fields read by conditions
  /// </summary>
  public static SessionFields<SessionData> Fields { get; } = new(session => session.Owner,
                                                                 session => session.CreatedUnder,
                                                                 session => session.SharedWith,
                                                                 session => session.DelegatedTo);

  /// <summary>
  ///   The facts a condition reads from a stored session. A stored value that is not a principal is left out with a
  ///   warning: it gives no access
  /// </summary>
  /// <param name="session">The stored session</param>
  /// <param name="logger">Logger warned of the values left out</param>
  /// <returns>The facts</returns>
  public static SessionFacts Facts(SessionData session,
                                   ILogger     logger)
  {
    return new SessionFacts(session.Owner is null
                              ? null
                              : Parse(session.Owner,
                                      nameof(SessionData.Owner)),
                            ParseAll(session.CreatedUnder,
                                     nameof(SessionData.CreatedUnder)),
                            ParseAll(session.SharedWith,
                                     nameof(SessionData.SharedWith)),
                            ParseAll(session.DelegatedTo,
                                     nameof(SessionData.DelegatedTo)));

    IReadOnlyCollection<Principal> ParseAll(IEnumerable<string> values,
                                            string              field)
      => values.Select(value => Parse(value,
                                      field))
               .OfType<Principal>()
               .ToList();

    Principal? Parse(string value,
                     string field)
    {
      if (Principal.TryParse(value,
                             out var principal))
      {
        return principal;
      }

      logger.LogWarning("Session {SessionId} records {Value} in {Field}, which is not a principal: it is ignored and gives no access",
                        session.SessionId,
                        value,
                        field);
      return null;
    }
  }
}
