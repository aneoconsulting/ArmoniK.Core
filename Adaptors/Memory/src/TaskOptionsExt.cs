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

using ArmoniK.Core.Base.DataStructures;

namespace ArmoniK.Core.Adapters.Memory;

/// <summary>
///   Extensions of <see cref="TaskOptions" /> used by the in-memory tables
/// </summary>
internal static class TaskOptionsExt
{
  /// <summary>
  ///   Copy the options, so that the copy does not share its dictionary of generic options
  /// </summary>
  /// <param name="options">Options to copy</param>
  /// <returns>
  ///   The copy of the options
  /// </returns>
  public static TaskOptions Copy(this TaskOptions options)
    => options with
       {
         Options = new Dictionary<string, string>(options.Options),
       };
}
