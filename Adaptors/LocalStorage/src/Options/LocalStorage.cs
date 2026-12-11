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

using JetBrains.Annotations;

namespace ArmoniK.Core.Adapters.LocalStorage.Options;

public class LocalStorage
{
  public const string SettingSection = nameof(LocalStorage);

  internal static readonly LocalStorage Default = new();

  public string Path
  {
    get;
    [UsedImplicitly]
    set;
  } = System.IO.Path.Combine(System.IO.Path.GetTempPath(),
                             "ArmoniK");

  public int ChunkSize
  {
    get;
    [UsedImplicitly]
    init;
  } = 64 * 1024;

  /// <summary>
  ///   If larger than 0, specify how many characters of the keys are used as the folder prefix.
  /// </summary>
  /// <example>
  ///   If <see cref="Path" /> is "/tmp/ArmoniK", <see cref="SplitPathAt" /> is 3, and key is
  ///   "123e4567-e89b-12d3-a456-426614174000":
  ///   its full path will be "/tmp/ArmoniK/123.d/e4567-e89b-12d3-a456-426614174000"
  /// </example>
  public int SplitPathAt
  {
    get;
    [UsedImplicitly]
    init;
  } = 3;

  /// <summary>
  ///   Number of tasks to be used in parallel execution (deletes, metadata lookups).
  /// </summary>
  public int DegreeOfParallelism { get; set; }

  /// <summary>
  ///   Number of chunks of an object read or written concurrently, at their offsets in its file.
  ///   On a parallel file system, several streams on one file reach a higher throughput than one, if
  ///   <see cref="ChunkSize" /> is large enough (a few MiB).
  ///   Above 1, input chunks larger than <see cref="ChunkSize" /> are sliced to <see cref="ChunkSize" /> so that
  ///   they are written concurrently: use a <see cref="ChunkSize" /> of 1 MiB or more, ideally the stripe size of the
  ///   file system, since smaller chunks cost more than they gain (up to 36% slower writes measured with 64 KiB).
  ///   A read keeps up to (<see cref="ChunkParallelism" /> + 2) chunks in memory.
  ///   1 (the default) reads and writes the chunks one after the other; 0 uses the number of threads, and a negative
  ///   value removes the limit.
  /// </summary>
  public int ChunkParallelism
  {
    get;
    [UsedImplicitly]
    init;
  } = 1;
}
