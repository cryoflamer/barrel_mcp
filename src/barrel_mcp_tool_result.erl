%%%-------------------------------------------------------------------
%%% @author Benoit Chesneau
%%% @copyright 2024-2026 Benoit Chesneau
%%% @doc The CallToolResult of a call that did not produce a valid
%%% result: a tool that could not run, arguments its input schema
%%% refuses, or a result its output schema refuses.
%%%
%%% Every transport answers with these, so a failed call reads the same
%%% inline over any transport. In a task, refused input or output is a
%%% tool execution error and the task completes with that result (MCP
%%% tasks extension, "Task Execution Errors"); a tool that could not run
%%% fails the task with {@link failure_error/1}.
%%%
%%% Both Python SDK generations turn every exception in the tool-call
%%% handler into a CallToolResult with `isError', never a protocol error
%%% (v2 mcp/server/mcpserver/server.py:424, v1 lowlevel/server.py:472),
%%% and an unknown tool raises ToolError("Unknown tool: ...") into that
%%% same branch (tools/tool_manager.py:72). That is what clients on the
%%% wire expect and what the official conformance runner asserts.
%%% 2026-07-28/server/tools.mdx:742-745 lists an unknown tool under
%%% protocol errors instead. The reference implementation wins here;
%%% this note is so the disagreement is not rediscovered.
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_mcp_tool_result).

-export([failure/1, failure_error/1, invalid_input/1, invalid_output/0]).

%% @doc A tool that could not run. Only the unknown-tool case names the
%% tool; anything else is a fixed text, since a crash reason can hold
%% paths or secret-bearing terms. Details stay in the server log.
-spec failure(term()) -> map().
failure({error, {not_found, tool, Name}}) when is_binary(Name) ->
    error_result(<<"Unknown tool: ", Name/binary>>);
failure(_Reason) ->
    error_result(<<"Internal tool error">>).

%% @doc The JSON-RPC error a task records for a tool that could not run.
%% A crash inside a task is a protocol-level failure there: the task is
%% `failed' and carries this error, as the official conformance runner
%% asserts (sep-2663-tasks-get-status-failed). Same texts as
%% {@link failure/1}.
-spec failure_error(term()) -> #{binary() => integer() | binary()}.
failure_error({error, {not_found, tool, Name}}) when is_binary(Name) ->
    #{<<"code">> => -32602, <<"message">> => <<"Unknown tool: ", Name/binary>>};
failure_error(_Reason) ->
    #{<<"code">> => -32603, <<"message">> => <<"Internal tool error">>}.

%% @doc Arguments the tool's input schema refuses. The errors are
%% returned: a model can correct its arguments from them.
-spec invalid_input(term()) -> map().
invalid_input(Errors) ->
    error_result(iolist_to_binary(io_lib:format("Invalid tool input: ~p", [Errors]))).

%% @doc A result the tool's output schema refuses. The caller cannot fix
%% the server's tool, so the errors are logged, not returned.
-spec invalid_output() -> map().
invalid_output() ->
    error_result(<<"Tool output does not match its output schema">>).

error_result(Text) ->
    #{
        <<"content">> => [#{<<"type">> => <<"text">>, <<"text">> => Text}],
        <<"isError">> => true
    }.
