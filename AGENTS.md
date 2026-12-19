# Working on raft-fable

The protocol lives in `Raft`. Add protocol tests to `Raft.Test` and check the `RaftFable` and `RaftExplorer` consumers when changing public types.

Run these checks from the repository root.

```sh
dotnet build Raft.sln --configuration Release
dotnet test Raft.sln
dotnet tool restore
dotnet tool run fantomas --check .
```
