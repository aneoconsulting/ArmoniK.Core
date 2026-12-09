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

using ArmoniK.Utils.DocAttribute;

namespace ArmoniK.Core.Common.Injection.Options;

/// <summary>
///   Configuration for <see cref="gRPC.Services.Submitter" />.
/// </summary>
[ExtractDocumentation("Options for Submitter")]
public class Submitter
{
  /// <summary>
  ///   Path to the section containing the values in the configuration object
  /// </summary>
  public const string SettingSection = nameof(Submitter);

  /// <summary>
  ///   Name of the default partition in which submit tasks
  /// </summary>
  public string DefaultPartition { get; set; } = string.Empty;

  /// <summary>
  ///   Specify the maximum number of errors a submitter can encounter before being considered unhealthy
  ///   Negative values disable the check
  /// </summary>
  public int MaxErrorAllowed { get; set; } = 5;


  /// <summary>
  ///   Delete the payload of a task once the task succeeds.
  ///   The retries of a task share its payload: it is kept while the task is retried, and deleted when an attempt succeeds.
  ///   The payload of a task that ends in error or timeout is kept until the session is purged or the result is deleted.
  ///   default: false
  /// </summary>
  public bool DeletePayload { get; set; } = false;

  /// <summary>
  ///   Parallelism used in the control plane when possible. Defaults to the number of threads.
  /// </summary>
  public int DegreeOfParallelism { get; set; } = 0;

  /// <summary>
  ///   Preferred message size for streamed upload and download.
  ///   Serves as the threshold to switch from unitary CreateResults to UploadResultData in client codes.
  /// </summary>
  /// <remarks>
  ///   The value must be less than the limit of gRPC messages accepted by the server.
  /// </remarks>
  public int PreferredMessageSize { get; set; } = 2 * 1024 * 1024;

  /// <summary>
  ///   Grace delay before the control plane aborts all on-going RPCs when shutting down.
  /// </summary>
  public TimeSpan GraceDelay { get; set; } = TimeSpan.FromSeconds(15);

  /// <summary>
  ///   Time to wait, after the maximum number of errors has been recorded, before the control plane triggers its own
  ///   shutdown. Acts as a backstop in case the orchestrator does not initiate the shutdown first.
  /// </summary>
  public TimeSpan SelfTerminationDelay { get; set; } = TimeSpan.FromSeconds(10);
}
