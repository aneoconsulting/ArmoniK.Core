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
using System.Threading;
using System.Threading.Tasks;

using ArmoniK.Core.Base;

namespace ArmoniK.Core.Common.Tests.Helpers;

public class SimpleQueueMessageHandler : IQueueMessageHandler
{
  private readonly TaskCompletionSource disposed_ = new(TaskCreationOptions.RunContinuationsAsynchronously);

  /// <summary>
  ///   Completes when the message has been disposed (ie: released to the queue)
  /// </summary>
  public Task Disposed
    => disposed_.Task;

  /// <summary>
  ///   Outputs declared through <see cref="SetOutputs" />, <c>null</c> when it was not called
  /// </summary>
  public IReadOnlyCollection<(string Id, long Size)>? Outputs { get; private set; }

  public ValueTask DisposeAsync()
  {
    disposed_.TrySetResult();
    GC.SuppressFinalize(this);
    return ValueTask.CompletedTask;
  }

  public CancellationToken  CancellationToken { get; set; }
  public string             MessageId         { get; init; } = "";
  public string             TaskId            { get; set; }  = "";
  public QueueMessageStatus Status            { get; set; }
  public DateTime           ReceptionDateTime { get; init; } = DateTime.UtcNow;

  public void SetOutputs(IReadOnlyCollection<(string Id, long Size)> outputs)
    => Outputs = outputs;
}
