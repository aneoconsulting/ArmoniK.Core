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

using ArmoniK.Core.Base.DataStructures;
using ArmoniK.Core.Common.Pollster;
using ArmoniK.Core.Common.Storage;
using ArmoniK.Utils;

namespace ArmoniK.Core.Common.Tests.Helpers;

public class SimpleAgent(string token,
                         string folder) : IAgent
{
  public List<string> NotifiedResults = new();

  public string Token { get; } = token;

  public string Folder { get; } = folder;

  public string SessionId
    => "session";

  public ICollection<string> CreatedResultIds
    => NotifiedResults.AsICollection();

  public Task CreateResultsAndSubmitChildTasksAsync(CancellationToken cancellationToken,
                                                    Action?           resultsStored = null)
  {
    resultsStored?.Invoke();
    return Task.CompletedTask;
  }

  public Task<string> GetCommonData(string            token,
                                    string            resultId,
                                    CancellationToken cancellationToken)
    => throw new NotImplementedException();

  public Task<string> GetDirectData(string            token,
                                    string            resultId,
                                    CancellationToken cancellationToken)
    => throw new NotImplementedException();

  public Task<string> GetResourceData(string            token,
                                      string            resultId,
                                      CancellationToken cancellationToken)
    => throw new NotImplementedException();

  public Task<ICollection<Result>> CreateResultsMetaData(string                             token,
                                                         IEnumerable<ResultCreationRequest> requests,
                                                         CancellationToken                  cancellationToken)
    => Task.FromResult(Array.Empty<Result>()
                            .AsICollection());

  public Task<ICollection<TaskCreationRequest>> SubmitTasks(ICollection<TaskSubmissionRequest> requests,
                                                            TaskOptions?                       taskOptions,
                                                            string                             sessionId,
                                                            string                             token,
                                                            CancellationToken                  cancellationToken)
    => Task.FromResult(Array.Empty<TaskCreationRequest>()
                            .AsICollection());

  public Task<ICollection<Result>> CreateResults(string                                                                  token,
                                                 IEnumerable<(ResultCreationRequest request, ReadOnlyMemory<byte> data)> requests,
                                                 CancellationToken                                                       cancellationToken)
    => Task.FromResult(Array.Empty<Result>()
                            .AsICollection());

  public Task<ICollection<string>> NotifyResultData(string              token,
                                                    ICollection<string> resultIds,
                                                    CancellationToken   cancellationToken)
  {
    NotifiedResults.AddRange(resultIds);
    return Task.FromResult(resultIds);
  }

  public void Dispose()
    => GC.SuppressFinalize(this);
}
