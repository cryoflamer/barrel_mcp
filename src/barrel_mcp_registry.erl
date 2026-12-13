%%%-------------------------------------------------------------------
%%% @author Benoit Chesneau
%%% @copyright 2024-2026 Benoit Chesneau
%%% @doc Handler registry for MCP tools, resources, and prompts.
%%%
%%% This module manages the registration and lookup of MCP handlers
%%% using a gen_statem for atomic write operations and persistent_term
%%% for O(1) read operations.
%%%
%%% == Architecture ==
%%%
%%% The registry uses a two-tier storage approach:
%%% <ul>
%%%   <li>ETS table: Authoritative storage, owned by the gen_statem process</li>
%%%   <li>persistent_term: Read-only copy for lock-free O(1) lookups</li>
%%% </ul>
%%%
%%% This ensures that write operations are atomic and supervised,
%%% while reads are extremely fast and don't block on process calls.
%%%
%%% == States ==
%%%
%%% The registry has two states:
%%% <ul>
%%%   <li>`not_ready' - Initial state, waiting for initialization signal</li>
%%%   <li>`ready' - Accepting registrations and lookups</li>
%%% </ul>
%%%
%%% In `not_ready' state, all calls are postponed until the registry
%%% transitions to `ready'.
%%%
%%% == Configuration ==
%%%
%%% The registry can be configured to wait for an external process
%%% before becoming ready:
%%%
%%% ```
%%% %% In sys.config
%%% {barrel_mcp, [
%%%     {wait_for_proc, my_init_process}
%%% ]}.
%%% '''
%%%
%%% If not configured, the registry becomes ready immediately after init.
%%%
%%% == Running a tool ==
%%%
%%% {@link run_tool/3} spawns the handler in a fresh process (no link,
%%% no monitor) with `reply_to' in its context, and that process sends
%%% exactly one outcome message: `{tool_result, ...}',
%%% `{tool_error, ...}', `{tool_failed, ...}',
%%% `{tool_validation_failed, ...}', `{tool_output_invalid, ...}' or
%%% `{tool_input_required, ...}'.
%%% Who receives it (the request process, a relay, a collector) is
%%% the transport's decision; see the Server Internals guide.
%%% {@link task_support/1} is what that decision reads.
%%%
%%% == Owners ==
%%%
%%% A registration made with `owner => Pid' belongs to `Pid': the
%%% registry monitors it once, however many entries it holds, and when
%%% it exits removes them all with one snapshot update and one
%%% `list_changed' per type. A name an owner holds is refused to anyone
%%% else, and an entry registered without an owner cannot be replaced by
%%% an owned one, so a dynamically loaded tool never silently takes the
%%% place of an application's own under the same name. The ETS table
%%% belongs to the supervisor, so a registry that crashes restarts with
%%% every entry, rebuilds the snapshot and monitors the owners again.
%%%
%%% == Scopes ==
%%%
%%% A name is a binary, shared by every listener, or `{Scope, Name}',
%%% served only by listeners of `Scope' (see {@link resolve/3}). There
%%% the scoped entry takes the place of a shared one of the same `Name',
%%% which is the point: the registrant names the scope, and every other
%%% listener still serves the shared entry. Owner rules apply to each
%%% registry name on its own.
%%%
%%% == Sections, in file order ==
%%%
%%% <ul>
%%%   <li>API: readiness, `reg/4,5', `reg_many/2', `unreg/2,3',
%%%       `unreg_many/2,3', `run/3,4',
%%%       `run_tool/3', `find/2,3', `resolve/3', `entries/2',
%%%       `callable/3', `all/0,1',
%%%       `task_support/1,2'.</li>
%%%   <li>gen_statem callbacks: the two states.</li>
%%%   <li>Internal functions: the ETS table, the persistent_term
%%%       snapshot, option parsing, handler invocation.</li>
%%% </ul>
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_mcp_registry).
-behaviour(gen_statem).

-include("barrel_mcp.hrl").

%% API
-export([task_support/1, task_support/2, task_provider/1, task_provider/2, task_providers/0]).
-export([
    start_link/0,
    ensure_table/0,
    wait_for_ready/0,
    wait_for_ready/1,
    reg/4,
    reg/5,
    reg_many/2,
    unreg/2,
    unreg/3,
    unreg_many/2,
    unreg_many/3,
    run/3,
    run/4,
    run_tool/3,
    cancel_tool/3,
    param_header_names/0,
    param_header_names/1,
    valid_scope/1,
    run_completion/3,
    find/2,
    find/3,
    resolve/3,
    entries/2,
    reg_name/2,
    completion_key/3,
    callable/3,
    all/0,
    all/1
]).

%% A name registered for one scope: `{Scope, Name}', `Name' being what a
%% client sees on the wire.
-type scope() :: atom() | binary().
-type reg_name() :: binary() | {scope(), binary()}.
-export_type([scope/0, reg_name/0]).

%% gen_statem callbacks
-export([
    init/1,
    callback_mode/0,
    not_ready/3,
    ready/3,
    terminate/3
]).

-define(SERVER, ?MODULE).
-define(DEFAULT_TIMEOUT, 5000).

%%====================================================================
%% API
%%====================================================================

%% @doc Create the registry's table if it does not exist yet. Called by
%% the supervisor, which then owns it, so the table outlives a registry
%% restart; the registry calls it too, for a registry started on its own.
-spec ensure_table() -> ok.
ensure_table() ->
    case ets:whereis(?REGISTRY_TABLE) of
        undefined ->
            ?REGISTRY_TABLE = ets:new(?REGISTRY_TABLE, [
                named_table,
                public,
                set,
                {read_concurrency, true}
            ]),
            ok;
        _ ->
            ok
    end.

%% @doc Start the registry server.
%%
%% This is called by the supervisor during application startup.
%% You typically don't need to call this directly.
%%
%% @returns `{ok, Pid}' on success
-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_statem:start_link({local, ?SERVER}, ?MODULE, [], []).

%% @doc Wait for the registry to be ready.
%%
%% Blocks until the registry transitions to the `ready' state.
%% Uses the default timeout of 5 seconds.
%%
%% This is useful during application startup to ensure the registry
%% is ready before registering handlers.
%%
%% == Example ==
%%
%% ```
%% application:ensure_all_started(barrel_mcp),
%% ok = barrel_mcp_registry:wait_for_ready(),
%% %% Now safe to register handlers
%% '''
%%
%% @returns `ok' when ready, `{error, timeout}' on timeout
%% @see wait_for_ready/1
-spec wait_for_ready() -> ok | {error, timeout}.
wait_for_ready() ->
    wait_for_ready(?DEFAULT_TIMEOUT).

%% @doc Wait for the registry to be ready with a custom timeout.
%%
%% @param Timeout Maximum time to wait in milliseconds, or `infinity'
%% @returns `ok' when ready, `{error, timeout}' on timeout,
%%          `{error, not_started}' if registry process not running
-spec wait_for_ready(Timeout :: timeout()) -> ok | {error, timeout | not_started}.
wait_for_ready(Timeout) ->
    try
        gen_statem:call(?SERVER, wait_for_ready, Timeout)
    catch
        exit:{timeout, _} ->
            {error, timeout};
        exit:{noproc, _} ->
            {error, not_started}
    end.

%% @doc Register a handler with default options.
%%
%% Equivalent to `reg(Type, Name, Module, Function, #{})'.
%%
%% @param Type Handler type: `tool', `resource', or `prompt'
%% @param Name Unique name for this handler
%% @param Module Module containing the handler function
%% @param Function Handler function name (must be exported with arity 1)
%% @returns `ok' on success, `{error, Reason}' on failure
%% @see reg/5
-spec reg(Type, Name, Module, Function) -> ok | {error, term()} when
    Type :: handler_type(),
    Name :: reg_name(),
    Module :: module(),
    Function :: atom().
reg(Type, Name, Module, Function) ->
    reg(Type, Name, Module, Function, #{}).

%% @doc Register a handler with options.
%%
%% Registers a handler function with the MCP server. The handler
%% will be callable via the corresponding MCP protocol methods
%% (tools/call, resources/read, prompts/get).
%%
%% This is an atomic operation that goes through the gen_statem.
%%
%% == Options by Type ==
%%%
%%% For every type, `owner' - the pid the entry belongs to (see Owners
%%% above). A name held by another owner, or held without an owner when
%%% one is given (and the other way round), is refused with
%%% `{error, {name_taken, Name}}'. The same owner registering a name
%%% again replaces its own entry.
%%%
%%% For `tool':
%%% <ul>
%%%   <li>`description' - Tool description</li>
%%%   <li>`input_schema' - JSON Schema for input validation</li>
%%%   <li>`data' - any term, handed to an arity-2 handler as
%%%       `tool_data' in its `Ctx' and never sent to a client. It is
%%%       copied into the snapshot every reader shares, so keep it
%%%       small: a key, a pid, a short tuple.</li>
%%% </ul>
%%%
%%% For `resource':
%%% <ul>
%%%   <li>`name' - Resource display name</li>
%%%   <li>`uri' - Resource URI</li>
%%%   <li>`description' - Resource description</li>
%%%   <li>`mime_type' - MIME type (default: text/plain)</li>
%%% </ul>
%%%
%%% For `prompt':
%%% <ul>
%%%   <li>`description' - Prompt description</li>
%%%   <li>`arguments' - List of argument definitions</li>
%%% </ul>
%%
%% @param Type Handler type
%% @param Name Unique name
%% @param Module Handler module
%% @param Function Handler function (exported with arity 1, or arity 2
%%        to receive the request `Ctx')
%% @param Opts Type-specific options
%% @returns `ok' on success, `{error, {function_not_exported, M, F, 1}}'
%%          if the function doesn't exist
-spec reg(Type, Name, Module, Function, Opts) -> ok | {error, term()} when
    Type :: handler_type(),
    Name :: reg_name(),
    Module :: module(),
    Function :: atom(),
    Opts :: map().
reg(Type, Name, Module, Function, Opts) when is_atom(Type) ->
    gen_statem:call(?SERVER, {reg, Type, Name, Module, Function, Opts}).

%% @doc Unregister a handler.
%%
%% Removes a previously registered handler. After unregistration,
%% the handler will no longer appear in list operations and calls
%% to it will return not_found errors.
%%
%% This is an atomic operation that goes through the gen_statem.
%%
%% @param Type Handler type
%% @param Name Handler name to unregister
%% @returns `ok' (always succeeds, even if handler didn't exist)
-spec unreg(Type :: handler_type(), Name :: reg_name()) -> ok.
unreg(Type, Name) ->
    gen_statem:call(?SERVER, {unreg, Type, Name}).

%% @doc Unregister a handler only if `Owner' registered it.
%%
%% Answers `ok' whether or not anything was removed, so an owner
%% cleaning up after itself cannot delete an entry another process
%% registered under the same name since.
-spec unreg(Type :: handler_type(), Name :: reg_name(), Owner :: pid()) -> ok.
unreg(Type, Name, Owner) when is_pid(Owner) ->
    gen_statem:call(?SERVER, {unreg, Type, Name, Owner}).

%% @doc Register several handlers of one type at once.
%%
%% Every entry is checked as {@link reg/5} would check it before
%% anything is written. If one is refused, nothing is registered and
%% the answer is `{error, {Name, Reason}}', `{error, Reason}' being what
%% `reg/5' answers for that entry; a name given twice is
%% `{error, {Name, duplicate_name}}' and an element that is not a
%% `{Name, Module, Function, Opts}' tuple `{error, {invalid_entry, E}}'.
%% Otherwise all are written with one snapshot update and one
%% `list_changed'.
-spec reg_many(Type :: handler_type(), Entries :: [{reg_name(), module(), atom(), map()}]) ->
    ok | {error, term()}.
reg_many(Type, Entries) when is_atom(Type), is_list(Entries) ->
    gen_statem:call(?SERVER, {reg_many, Type, Entries}).

%% @doc Unregister several handlers of one type with one snapshot
%% update and one `list_changed'. Names not registered are skipped.
-spec unreg_many(Type :: handler_type(), Names :: [reg_name()]) -> ok.
unreg_many(Type, Names) when is_atom(Type), is_list(Names) ->
    gen_statem:call(?SERVER, {unreg_many, Type, Names, any}).

%% @doc As {@link unreg_many/2}, removing only the entries `Owner'
%% registered.
-spec unreg_many(Type :: handler_type(), Names :: [reg_name()], Owner :: pid()) -> ok.
unreg_many(Type, Names, Owner) when is_atom(Type), is_list(Names), is_pid(Owner) ->
    gen_statem:call(?SERVER, {unreg_many, Type, Names, Owner}).

%% @doc Execute a handler.
%%
%% Looks up and executes a handler with the given arguments.
%% This is a read operation that uses persistent_term directly,
%% bypassing the gen_statem process for maximum performance.
%%
%% == Example ==
%%
%% ```
%% {ok, Result} = barrel_mcp_registry:run(tool, <<"search">>, #{
%%%     <<"query">> => <<"erlang">>
%% }).
%% '''
%%
%% @param Type Handler type
%% @param Name Handler name
%% @param Args Arguments to pass to the handler
%% @returns `{ok, Result}' on success, `{error, {not_found, Type, Name}}'
%%          if handler doesn't exist, `{error, {Class, Reason, Stack}}'
%%          if handler throws
-spec run(Type, Name, Args) -> {ok, term()} | {error, term()} when
    Type :: handler_type(),
    Name :: reg_name(),
    Args :: map().
run(Type, Name, Args) ->
    run(Type, Name, Args, #{}).

%% @doc Variant of {@link run/3} that threads a context to arity-2
%% handlers.
%%
%% `Ctx' is merged under the `tool_name' every handler already gets, so
%% a caller that has a request context (the wire path) can pass the
%% `mcp_ctx' and `mrtr' keys `barrel_mcp:input/2' and
%% `client_supports/2' read, and one that does not (a local invoke)
%% passes nothing and sees today's behaviour.
-spec run(Type, Name, Args, Ctx) -> {ok, term()} | {error, term()} when
    Type :: handler_type(),
    Name :: reg_name(),
    Args :: map(),
    Ctx :: map().
run(Type, Name, Args, Ctx) when is_map(Ctx) ->
    case find(Type, Name) of
        {ok, #{module := M, function := F} = Handler} ->
            try
                %% Mirror invoke_tool_handler/5: prefer the arity-2 form so
                %% a local invoke reaches the same handlers the wire does.
                Result =
                    case exported(M, F, 2) of
                        true -> M:F(Args, handler_ctx(Name, Handler, Ctx));
                        false -> M:F(Args)
                    end,
                {ok, Result}
            catch
                Class:Reason:Stack ->
                    {error, {Class, Reason, Stack}}
            end;
        error ->
            {error, {not_found, Type, Name}}
    end.

%% @doc Run a completion handler synchronously. Completion handlers
%% are arity 2: `(PartialValue, Ctx)'.
-spec run_completion(Key :: reg_name(), Value :: binary(), Ctx :: map()) ->
    {ok, term()} | {error, term()}.
run_completion(Key, Value, Ctx) ->
    case find(completion, Key) of
        {ok, #{module := M, function := F}} ->
            try
                {ok, M:F(Value, Ctx)}
            catch
                Class:Reason:Stack ->
                    {error, {Class, Reason, Stack}}
            end;
        error ->
            {error, {not_found, completion, Key}}
    end.

%% @doc Execute a tool handler asynchronously. Spawns a worker that
%% calls `Mod:Fun(Args, Ctx)' (when arity 2 is exported) or
%% `Mod:Fun(Args)' otherwise. `Ctx' carries `tool_name', the name the
%% tool was invoked under, and `tool_data' when the tool was registered
%% with `data', so one handler can serve many registered tools (as an
%% MCP gateway does). The worker reports back to
%% `maps:get(reply_to, Ctx)' as either:
%% <ul>
%%   <li>`{tool_result, RequestId, Result}' on a normal return</li>
%%   <li>`{tool_error, RequestId, Content}' for `{tool_error, _}'</li>
%%   <li>`{tool_failed, RequestId, Reason}' on exception</li>
%%   <li>`{tool_validation_failed, RequestId, Errors}' if input
%%       validation was enabled and the args didn't match
%%       `input_schema'.</li>
%%   <li>`{tool_output_invalid, RequestId}' if output validation was
%%       enabled and the result did not match `output_schema', or was not
%%       structured at all.</li>
%%   <li>`{tool_task, RequestId, TaskId}' for `{task, TaskId}' from a
%%       tool registered with `task_provider'.</li>
%% </ul>
%%
%% Returns the worker pid. A tool the caller behind `mcp_ctx' may not
%% call is `{error, {not_found, tool, Name}}', as an unknown one is.
-spec run_tool(Name :: reg_name(), Args :: map(), Ctx :: map()) ->
    {ok, pid()} | {error, term()}.
run_tool(Name, Args, Ctx) ->
    case resolve(tool, Name, maps:get(mcp_ctx, Ctx, undefined)) of
        {ok, _RegName, Handler} ->
            ReplyTo = maps:get(reply_to, Ctx),
            RequestId = maps:get(request_id, Ctx),
            Pid = spawn(fun() ->
                run_tool_worker(Name, Args, Ctx, Handler, ReplyTo, RequestId)
            end),
            {ok, Pid};
        error ->
            {error, {not_found, tool, wire_name(Name)}}
    end.

%% @doc Stop the worker of a cancelled tool call. A handler of arity 2
%% is sent `{cancel, RequestId}' and stops itself; if it is still
%% running after the `tool_cancel_grace' application setting (5000 ms
%% by default, `infinity' to wait for ever) its worker is killed. One
%% of arity 1 cannot see the message, so its worker is killed at once,
%% as is the worker of a tool unregistered since the call started.
-spec cancel_tool(Name :: reg_name(), Worker :: pid(), RequestId :: term()) -> ok.
cancel_tool(Name, Worker, RequestId) ->
    Cooperative =
        case find(tool, Name) of
            {ok, #{module := M, function := F}} -> exported(M, F, 2);
            error -> false
        end,
    _ =
        case Cooperative of
            true ->
                Worker ! {cancel, RequestId},
                kill_after(cancel_grace(), Worker);
            false ->
                exit(Worker, kill)
        end,
    ok.

%% A cancelled call has no waiter left to time it out, so a handler
%% that ignores the message would otherwise run unbounded.
kill_after(infinity, _Worker) ->
    ok;
kill_after(Grace, Worker) ->
    spawn(fun() ->
        Ref = monitor(process, Worker),
        receive
            {'DOWN', Ref, process, Worker, _Reason} -> ok
        after Grace -> exit(Worker, kill)
        end
    end).

cancel_grace() ->
    case application:get_env(barrel_mcp, tool_cancel_grace, ?MCP_DEFAULT_CANCEL_GRACE) of
        infinity -> infinity;
        T when is_integer(T), T >= 0, T =< ?MCP_MAX_TIMEOUT -> T;
        _ -> ?MCP_DEFAULT_CANCEL_GRACE
    end.

run_tool_worker(Name, Args, Ctx0, Handler, ReplyTo, RequestId) ->
    %% Gateways register many tools against one handler; without the name
    %% an arity-2 handler cannot tell which tool it is serving.
    Ctx = handler_ctx(Name, Handler, Ctx0),
    %% Optional input validation against the registered input_schema.
    case validate_tool_input(Args, Handler) of
        ok ->
            invoke_tool_handler(Args, Ctx, Handler, ReplyTo, RequestId);
        {error, Errors} ->
            ReplyTo ! {tool_validation_failed, RequestId, Errors}
    end.

%% `tool_name' is the name the client called, whatever scope it was
%% registered for; `tool_scope' the scope the call was served in, so a
%% handler shared by several tenants can tell them apart. `tool_data' is
%% there only for a tool registered with `data', so a handler never
%% mistakes "none given" for a value.
handler_ctx(Name, Handler, Ctx) ->
    Base = Ctx#{tool_name => wire_name(Name)},
    Scoped =
        case served_scope(Name, Ctx) of
            undefined -> Base;
            Scope -> Base#{tool_scope => Scope}
        end,
    case Handler of
        #{data := Data} -> Scoped#{tool_data => Data};
        _ -> Scoped
    end.

served_scope({Scope, _}, _Ctx) -> Scope;
served_scope(_Wire, Ctx) -> scope_of(maps:get(mcp_ctx, Ctx, undefined)).

%% The validators were compiled from the normalised schemas when the
%% tool was registered, so a call neither compiles a schema nor misses an
%% atom-keyed one.
validate_tool_input(Args, #{input_validator := Validator}) ->
    barrel_mcp_jsonschema:validate(Args, Validator, #{});
validate_tool_input(_Args, _Handler) ->
    ok.

invoke_tool_handler(
    Args,
    Ctx,
    #{module := M, function := F} = Handler,
    ReplyTo,
    RequestId
) ->
    try
        Result =
            case exported(M, F, 2) of
                true -> M:F(Args, Ctx);
                false -> M:F(Args)
            end,
        deliver_tool_result(Result, Handler, ReplyTo, RequestId)
    catch
        Class:Reason:Stack ->
            %% Log the full exception (with stack) server-side and
            %% surface only an opaque request-scoped reference to the
            %% client. The wire layer renders a generic "Internal tool
            %% error" text; operators cross-reference using the id.
            logger:error(
                "Tool handler crashed: ~p:~p ~p (request_id=~p, "
                "module=~p, function=~p)",
                [Class, Reason, Stack, RequestId, M, F]
            ),
            ReplyTo ! {tool_failed, RequestId, internal_error}
    end.

%% The handler cannot finish without more from the client. Under MRTR
%% it says so by returning rather than blocking, and the request ends
%% here; the client retries with what it gathered.
deliver_tool_result({input_required, Requests, State}, _Handler, ReplyTo, RequestId) when
    is_map(Requests)
->
    ReplyTo ! {tool_input_required, RequestId, Requests, State};
deliver_tool_result({task, TaskId}, #{task_provider := _}, ReplyTo, RequestId) when
    is_binary(TaskId)
->
    ReplyTo ! {tool_task, RequestId, TaskId};
deliver_tool_result({tool_error, Content}, _Handler, ReplyTo, RequestId) ->
    ReplyTo ! {tool_error, RequestId, Content};
deliver_tool_result({tool_error, Content, Meta}, _Handler, ReplyTo, RequestId) when
    is_map(Meta)
->
    ReplyTo ! {tool_error_meta, RequestId, Content, Meta};
deliver_tool_result({structured, Data}, Handler, ReplyTo, RequestId) ->
    deliver_structured(
        Data,
        default_content_for(Data),
        #{},
        Handler,
        ReplyTo,
        RequestId
    );
deliver_tool_result({structured, Data, Content}, Handler, ReplyTo, RequestId) ->
    deliver_structured(Data, Content, #{}, Handler, ReplyTo, RequestId);
deliver_tool_result(
    {structured_meta, Data, Content, Meta},
    Handler,
    ReplyTo,
    RequestId
) when is_map(Meta) ->
    deliver_structured(Data, Content, Meta, Handler, ReplyTo, RequestId);
deliver_tool_result({result_meta, Result, Meta}, Handler, ReplyTo, RequestId) when
    is_map(Meta)
->
    deliver_plain({tool_result_meta, RequestId, Result, Meta}, Handler, ReplyTo, RequestId);
deliver_tool_result(Result, Handler, ReplyTo, RequestId) ->
    deliver_plain({tool_result, RequestId, Result}, Handler, ReplyTo, RequestId).

%% "If an output schema is provided: Servers MUST provide structured
%% results that conform to this schema" (2026-07-28 server/tools.mdx).
%% A tool that asked to have its output checked and returned none is
%% refused like one whose output does not conform.
deliver_plain(Message, Handler, ReplyTo, RequestId) ->
    case checks_output(Handler) of
        true -> output_invalid(no_structured_content, Handler, ReplyTo, RequestId);
        false -> ReplyTo ! Message
    end.

deliver_structured(Data, Content, Meta, Handler, ReplyTo, RequestId) ->
    case validate_tool_output(Data, Handler) of
        ok when map_size(Meta) =:= 0 ->
            ReplyTo ! {tool_structured, RequestId, Data, Content};
        ok ->
            ReplyTo ! {tool_structured_meta, RequestId, Data, Content, Meta};
        {error, Errors} ->
            output_invalid(Errors, Handler, ReplyTo, RequestId)
    end.

%% The fault is in the server's tool, so the details go to its log and
%% the client is told only that the output was refused.
output_invalid(Why, #{module := M, function := F}, ReplyTo, RequestId) ->
    logger:warning(
        "Tool output refused by its output schema: ~p (request_id=~p, module=~p, function=~p)",
        [Why, RequestId, M, F]
    ),
    ReplyTo ! {tool_output_invalid, RequestId}.

checks_output(#{output_validator := _}) -> true;
checks_output(_Handler) -> false.

validate_tool_output(Data, #{output_validator := Validator}) ->
    barrel_mcp_jsonschema:validate(Data, Validator, #{});
validate_tool_output(_Data, _Handler) ->
    ok.

%% Build a sensible default human-readable content list when the
%% caller returned `{structured, Data}' without a Content companion.
default_content_for(Data) when is_binary(Data) ->
    [#{<<"type">> => <<"text">>, <<"text">> => Data}];
default_content_for(Data) when is_map(Data); is_list(Data) ->
    [
        #{
            <<"type">> => <<"text">>,
            <<"text">> => iolist_to_binary(json:encode(Data))
        }
    ];
default_content_for(Data) ->
    [
        #{
            <<"type">> => <<"text">>,
            <<"text">> => iolist_to_binary(io_lib:format("~p", [Data]))
        }
    ].

%% @doc Find a handler by type and name.
%%
%% Looks up handler metadata without executing it.
%% This is a read operation using persistent_term for O(1) lookup.
%%
%% @param Type Handler type
%% @param Name Handler name
%% @returns `{ok, HandlerMap}' if found, `error' otherwise
-spec find(Type :: handler_type(), Name :: reg_name()) -> {ok, map()} | error.
find(Type, Name) ->
    {Handlers, _} = snapshot(),
    case maps:find({Type, Name}, Handlers) of
        {ok, Handler} -> {ok, Handler};
        error -> error
    end.

%% @doc Find a handler for a request: one the caller behind `Ctx' may
%% not reach is `error', exactly as one that is not registered.
%%
%% `Ctx' is the request context (see `barrel_mcp_ctx'), or `undefined'
%% for a call made from inside the node, which reaches everything.
-spec find(Type :: handler_type(), Name :: reg_name(), Ctx :: map() | undefined) ->
    {ok, map()} | error.
find(Type, Name, Ctx) ->
    case resolve(Type, Name, Ctx) of
        {ok, _RegName, Handler} -> {ok, Handler};
        error -> error
    end.

%% @doc The entry a request reaches under `Name', and its registry name.
%%
%% A wire name (a binary) in a request served for scope `S' (the
%% context's `scope') reaches `{S, Name}' when that is registered, the
%% shared `Name' otherwise. The choice is made before the caller's
%% `visible/4' is asked: a scoped entry it may not see is `error', never
%% the shared one behind it, so hiding an entry cannot expose another
%% under the same name. A registry name (`{S, Name}') is looked up as is.
-spec resolve(Type :: handler_type(), Name :: reg_name(), Ctx :: map() | undefined) ->
    {ok, reg_name(), map()} | error.
resolve(Type, {_Scope, Wire} = RegName, Ctx) ->
    checked(Type, Wire, RegName, Ctx);
resolve(Type, Wire, Ctx) when is_binary(Wire) ->
    RegName =
        case scope_of(Ctx) of
            undefined ->
                Wire;
            Scope ->
                case find(Type, {Scope, Wire}) of
                    {ok, _} -> {Scope, Wire};
                    error -> Wire
                end
        end,
    checked(Type, Wire, RegName, Ctx);
resolve(_Type, _Name, _Ctx) ->
    error.

checked(Type, Wire, RegName, Ctx) ->
    case find(Type, RegName) of
        {ok, Handler} ->
            case callable(Type, {Wire, Handler}, Ctx) of
                true -> {ok, RegName, Handler};
                false -> error
            end;
        error ->
            error
    end.

scope_of(Ctx) when is_map(Ctx) -> maps:get(scope, Ctx, undefined);
scope_of(_Ctx) -> undefined.

%% @doc The entries of `Type' a listener of `Scope' serves, under the
%% names a client sees: the shared ones, with that scope's in place of a
%% shared one of the same name. `undefined' is the shared entries only.
%% Each handler of a scoped entry carries `scope'.
-spec entries(Type :: handler_type(), Scope :: scope() | undefined) -> [{binary(), map()}].
entries(Type, undefined) ->
    {Handlers, Meta} = snapshot(),
    [{Name, maps:get({Type, Name}, Handlers)} || Name <- indexed(Type, undefined, Meta)];
entries(Type, Scope) ->
    {Handlers, Meta} = snapshot(),
    Shared = #{Name => maps:get({Type, Name}, Handlers) || Name <- indexed(Type, undefined, Meta)},
    Scoped =
        #{
            Name => maps:get({Type, RegName}, Handlers)
         || {_, Name} = RegName <- indexed(Type, Scope, Meta)
        },
    maps:to_list(maps:merge(Shared, Scoped)).

indexed(Type, Scope, #{index := Index}) -> maps:get({Type, Scope}, Index, []);
indexed(_Type, _Scope, _Meta) -> [].

%% @doc The registry name of an entry `entries/2' listed as `Wire'.
-spec reg_name(binary(), map()) -> reg_name().
reg_name(Wire, #{scope := Scope}) -> {Scope, Wire};
reg_name(Wire, _Handler) -> Wire.

%% @doc The registry name of the completion for argument `Arg' of a
%% prompt or resource template, in the scope of the entry it completes.
-spec completion_key(prompt | resource_template, reg_name(), binary()) -> reg_name().
completion_key(Kind, {Scope, Name}, Arg) ->
    {Scope, completion_key(Kind, Name, Arg)};
completion_key(prompt, Name, Arg) ->
    <<"prompt:", Name/binary, ":", Arg/binary>>;
completion_key(resource_template, Uri, Arg) ->
    <<"resource_template:", Uri/binary, ":", Arg/binary>>.

wire_name({_Scope, Wire}) -> Wire;
wire_name(Wire) -> Wire.

%% @doc Whether the caller behind the request context `Ctx' may reach
%% `Entry' by name; see `barrel_mcp_auth:callable/4'.
-spec callable(Type :: handler_type(), Entry :: {binary(), map()}, Ctx :: map() | undefined) ->
    boolean().
callable(_Type, _Entry, undefined) ->
    true;
callable(Type, Entry, Ctx) ->
    barrel_mcp_auth:callable(
        barrel_mcp_ctx:auth_config(Ctx), Type, Entry, maps:get(auth_info, Ctx, undefined)
    ).

%% @doc List all handlers grouped by type.
%%
%% Returns a map with handler types as keys and lists of
%% `{Name, Metadata}' tuples as values.
%%
%% == Example ==
%%
%% ```
%% All = barrel_mcp_registry:all(),
%% %% Returns:
%% %% #{tool => [{<<"search">>, #{...}}],
%% %%   resource => [{<<"config">>, #{...}}],
%% %%   prompt => []}
%% '''
%%
%% @returns Map of type => handlers
-spec all() -> #{handler_type() => [{binary(), map()}]}.
all() ->
    {Handlers, _} = snapshot(),
    lists:foldl(
        fun({{Type, Name}, Handler}, Acc) ->
            TypeHandlers = maps:get(Type, Acc, []),
            Acc#{Type => [{Name, Handler} | TypeHandlers]}
        end,
        #{},
        maps:to_list(Handlers)
    ).

%% @doc List all handlers of a specific type.
%%
%% @param Type Handler type to list
%% @returns List of `{Name, Metadata}' tuples
-spec all(Type :: handler_type()) -> [{binary(), map()}].
all(Type) ->
    maps:get(Type, all(), []).

%%====================================================================
%% gen_statem callbacks
%%====================================================================

%% @private
callback_mode() ->
    state_functions.

%% @private
init([]) ->
    %% After a restart the table still holds every entry: rebuild the
    %% snapshot from it and watch the owners again. An owner that died
    %% meanwhile answers its monitor with `noproc' at once.
    ok = ensure_table(),
    sync_persistent_term(),
    Owners = lists:usort([O || {_, #{owner := O}} <- ets:tab2list(?REGISTRY_TABLE)]),
    %% `owners' maps each owner pid to its one monitor.
    Data = lists:foldl(fun monitor_owner/2, #{owners => #{}}, Owners),

    %% Check if we should wait for an external process
    case application:get_env(barrel_mcp, wait_for_proc) of
        {ok, Proc} when is_atom(Proc) ->
            %% Spawn a waiter to monitor for the process
            spawn_waiter(self(), Proc),
            {ok, not_ready, Data};
        _ ->
            %% Send ready message to trigger transition after init completes
            self() ! ready,
            {ok, not_ready, Data}
    end.

%% @private
%% State: not_ready - Registry is not yet ready to accept registrations

not_ready(info, ready, Data) ->
    {next_state, ready, Data};
not_ready({call, _From}, wait_for_ready, _Data) ->
    {keep_state_and_data, [postpone]};
not_ready({call, _From}, {reg, _Type, _Name, _Module, _Function, _Opts}, _Data) ->
    {keep_state_and_data, [postpone]};
not_ready({call, _From}, {unreg, _Type, _Name}, _Data) ->
    {keep_state_and_data, [postpone]};
not_ready({call, _From}, _, _Data) ->
    {keep_state_and_data, [postpone]};
not_ready(info, {'DOWN', _, process, _, _}, _Data) ->
    {keep_state_and_data, [postpone]}.

%% @private
%% State: ready - Registry is ready to accept registrations

ready(info, ready, _Data) ->
    keep_state_and_data;
ready({call, From}, wait_for_ready, _Data) ->
    {keep_state_and_data, [{reply, From, ok}]};
ready({call, From}, {reg, Type, Name, Module, Function, Opts}, Data) ->
    case prepare(Type, Name, Module, Function, Opts) of
        {ok, Entry} ->
            {keep_state, commit([Entry], Data), [{reply, From, ok}]};
        {error, _} = Err ->
            {keep_state_and_data, [{reply, From, Err}]}
    end;
ready({call, From}, {reg_many, Type, Entries}, Data) ->
    case prepare_all(Type, Entries, #{}, []) of
        {ok, []} ->
            {keep_state_and_data, [{reply, From, ok}]};
        {ok, Prepared} ->
            {keep_state, commit(Prepared, Data), [{reply, From, ok}]};
        {error, _} = Err ->
            {keep_state_and_data, [{reply, From, Err}]}
    end;
ready({call, From}, {unreg_many, Type, Names, Owner}, Data) ->
    Keys = [{Type, N} || N <- lists:usort(Names), held_by(holder({Type, N}), Owner)],
    Data1 =
        case Keys of
            [] -> Data;
            _ -> remove(Keys, Data)
        end,
    {keep_state, Data1, [{reply, From, ok}]};
ready({call, From}, {unreg, Type, Name}, Data) ->
    {keep_state, remove([{Type, Name}], Data), [{reply, From, ok}]};
ready({call, From}, {unreg, Type, Name, Owner}, Data) ->
    Data1 =
        case held_by(holder({Type, Name}), Owner) of
            true -> remove([{Type, Name}], Data);
            false -> Data
        end,
    {keep_state, Data1, [{reply, From, ok}]};
ready(info, {'DOWN', MRef, process, Pid, _Reason}, #{owners := Owners} = Data) ->
    case maps:find(Pid, Owners) of
        {ok, MRef} -> {keep_state, owner_down(Pid, Data)};
        _ -> keep_state_and_data
    end;
ready({call, From}, _, _Data) ->
    {keep_state_and_data, [{reply, From, {error, unknown_request}}]}.

%% @private
%% After a crash the supervisor starts a registry that rebuilds the
%% snapshot, and until then readers keep the last one.
terminate(Reason, _State, _Data) when
    Reason =:= normal; Reason =:= shutdown; element(1, Reason) =:= shutdown
->
    _ = persistent_term:erase(?REGISTRY_KEY),
    ok;
terminate(_Reason, _State, _Data) ->
    ok.

%%====================================================================
%% Internal functions
%%====================================================================

spawn_waiter(Parent, Proc) ->
    spawn_link(fun() -> wait_for_proc(Parent, Proc) end).

wait_for_proc(Parent, Proc) ->
    case whereis(Proc) of
        undefined ->
            timer:sleep(100),
            wait_for_proc(Parent, Proc);
        _Pid ->
            Parent ! ready
    end.

%% Everything that can refuse a registration, checked before anything
%% is written.
prepare(Type, Name, Module, Function, Opts) ->
    case {valid_name(Name), maps:is_key(scope, Opts)} of
        {false, _} ->
            {error, {invalid_name, Name}};
        {true, true} ->
            %% A scope is part of the name ({Scope, Name}); as an option it
            %% would silently register a shared entry.
            {error, {invalid_option, scope}};
        {true, false} ->
            prepare_named(Type, Name, Module, Function, Opts)
    end.

valid_name(Name) when is_binary(Name) -> true;
valid_name({Scope, Name}) when is_binary(Name) -> valid_scope(Scope);
valid_name(_) -> false.

%% @doc Whether `Scope' can name a scope: a binary, or an atom other
%% than `undefined'.
-spec valid_scope(term()) -> boolean().
valid_scope(Scope) when is_binary(Scope) -> true;
valid_scope(undefined) -> false;
valid_scope(Scope) -> is_atom(Scope).

prepare_named(Type, Name, Module, Function, Opts) ->
    %% Every handler but a completion may be arity 1 or arity 2. The
    %% arity-2 form takes a `Ctx': progress and cancel hooks for a tool,
    %% and for any of them the request context that multi round-trip
    %% requests need to ask the client for input.
    Arities =
        case Type of
            completion -> [2];
            _ -> [2, 1]
        end,
    case {owner_opt(Opts), any_exported(Module, Function, Arities)} of
        {{error, _} = Err, _} ->
            Err;
        {{ok, _}, false} ->
            {error, {function_not_exported, Module, Function, lists:max(Arities)}};
        {{ok, Owner}, true} ->
            case build_handler(Type, Module, Function, Opts) of
                {error, _} = Err ->
                    Err;
                Handler ->
                    case holder({Type, Name}) of
                        {held, Other} when Other =/= Owner ->
                            {error, {name_taken, Name}};
                        _ ->
                            {ok, {{Type, Name}, with_scope(with_owner(Handler, Owner), Name)}}
                    end
            end
    end.

%% A batch is checked whole before anything is written, so the first
%% refusal leaves the registry as it was.
prepare_all(_Type, [], _Seen, Acc) ->
    {ok, lists:reverse(Acc)};
prepare_all(Type, [{Name, Module, Function, Opts} | Rest], Seen, Acc) when
    is_atom(Module), is_atom(Function), is_map(Opts)
->
    case maps:is_key(Name, Seen) of
        true ->
            {error, {Name, duplicate_name}};
        false ->
            case prepare(Type, Name, Module, Function, Opts) of
                {ok, Entry} -> prepare_all(Type, Rest, Seen#{Name => true}, [Entry | Acc]);
                {error, Reason} -> {error, {Name, Reason}}
            end
    end;
prepare_all(_Type, [Bad | _], _Seen, _Acc) ->
    {error, {invalid_entry, Bad}}.

held_by({held, _}, any) -> true;
held_by({held, Owner}, Owner) -> true;
held_by(_, _) -> false.

owner_opt(Opts) ->
    case maps:find(owner, Opts) of
        error -> {ok, undefined};
        {ok, Pid} when is_pid(Pid) -> {ok, Pid};
        {ok, Bad} -> {error, {invalid_owner, Bad}}
    end.

with_scope(Handler, {Scope, _}) -> Handler#{scope => Scope};
with_scope(Handler, _Name) -> Handler.

with_owner(Handler, undefined) -> Handler;
with_owner(Handler, Owner) -> Handler#{owner => Owner}.

%% The holder of an entry registered without an owner is `undefined',
%% so such an entry is replaced by another without an owner, as it
%% always was, and by nothing else.
holder(Key) ->
    case ets:lookup(?REGISTRY_TABLE, Key) of
        [] -> free;
        [{_, Handler}] -> {held, maps:get(owner, Handler, undefined)}
    end.

commit(Entries, Data) ->
    true = ets:insert(?REGISTRY_TABLE, Entries),
    sync_persistent_term(),
    broadcast_types([Key || {Key, _} <- Entries]),
    lists:foldl(fun monitor_owner/2, Data, [maps:get(owner, H, undefined) || {_, H} <- Entries]).

monitor_owner(undefined, Data) ->
    Data;
monitor_owner(Owner, #{owners := Owners} = Data) ->
    case maps:is_key(Owner, Owners) of
        true -> Data;
        false -> Data#{owners := Owners#{Owner => monitor(process, Owner)}}
    end.

remove(Keys, Data) ->
    Owners = lists:usort([O || K <- Keys, {held, O} <- [holder(K)], O =/= undefined]),
    lists:foreach(fun(K) -> true = ets:delete(?REGISTRY_TABLE, K) end, Keys),
    sync_persistent_term(),
    broadcast_types(Keys),
    lists:foldl(fun release_owner/2, Data, Owners).

%% An owner with nothing left registered is not watched any more, so
%% the monitors stay bounded by the owners that hold entries.
release_owner(Owner, #{owners := Owners} = Data) ->
    case ets:select_count(?REGISTRY_TABLE, [{{'_', #{owner => Owner}}, [], [true]}]) of
        0 ->
            case maps:take(Owner, Owners) of
                {MRef, Rest} ->
                    true = demonitor(MRef, [flush]),
                    Data#{owners := Rest};
                error ->
                    Data
            end;
        _ ->
            Data
    end.

owner_down(Owner, #{owners := Owners} = Data) ->
    Keys = ets:select(?REGISTRY_TABLE, [{{'$1', #{owner => Owner}}, [], ['$1']}]),
    lists:foreach(fun(K) -> true = ets:delete(?REGISTRY_TABLE, K) end, Keys),
    _ =
        case Keys of
            [] ->
                ok;
            _ ->
                sync_persistent_term(),
                broadcast_types(Keys)
        end,
    Data#{owners := maps:remove(Owner, Owners)}.

%% One notification per type and scope changed: a scope's entries are
%% announced to its own listeners only.
broadcast_types(Keys) ->
    lists:foreach(
        fun({Type, Scope}) -> broadcast_list_changed(Type, Scope) end,
        lists:usort([{T, scope_of_name(N)} || {T, N} <- Keys])
    ).

any_exported(Module, Function, Arities) ->
    lists:any(fun(A) -> exported(Module, Function, A) end, Arities).

%% `function_exported/3' answers for loaded modules only, and under
%% interactive code loading a handler module is loaded on first call,
%% which is this one. Without the load a valid registration is refused
%% and an arity-2 handler is invoked as arity 1.
exported(Module, Function, Arity) ->
    _ = code:ensure_loaded(Module),
    erlang:function_exported(Module, Function, Arity).

%% Legacy clients hear this on their session's SSE stream, modern ones
%% on a `subscriptions/listen' stream. One catalogue, two deliveries.
broadcast_list_changed(Type, Scope) ->
    barrel_mcp_session:broadcast_list_changed(Type, Scope),
    barrel_mcp_subscriptions:list_changed(Type, Scope).

build_handler(tool, Module, Function, Opts) ->
    InputSchema = maps:get(input_schema, Opts, #{type => <<"object">>}),
    %% Both schemas are checked here rather than on every call: a schema
    %% that is not one would otherwise fail at the worst moment, and a
    %% caller registering it can still do something about it.
    case {check_schemas(InputSchema, Opts), tool_timeout_opt(Opts)} of
        {{error, _} = SchemaErr, _} ->
            SchemaErr;
        {{ok, _}, {error, _} = TimeoutErr} ->
            TimeoutErr;
        {{ok, Validators}, {ok, Timeout}} ->
            build_tool(Module, Function, Opts, InputSchema, maps:merge(Timeout, Validators))
    end;
build_handler(resource, Module, Function, Opts) ->
    Base = #{
        module => Module,
        function => Function,
        name => maps:get(name, Opts, <<>>),
        uri => maps:get(uri, Opts, <<>>),
        description => maps:get(description, Opts, <<>>),
        mime_type => maps:get(mime_type, Opts, <<"text/plain">>)
    },
    Merged = maps:merge(Base, opt_field(cache_ttl_ms, Opts)),
    add_metadata(maps:merge(Merged, opt_field(annotations, Opts)), Opts);
build_handler(prompt, Module, Function, Opts) ->
    Base = #{
        module => Module,
        function => Function,
        name => maps:get(name, Opts, <<>>),
        description => maps:get(description, Opts, <<>>),
        arguments => maps:get(arguments, Opts, [])
    },
    add_metadata(maps:merge(Base, opt_field(annotations, Opts)), Opts);
build_handler(resource_template, Module, Function, Opts) ->
    Base = #{
        module => Module,
        function => Function,
        name => maps:get(name, Opts, <<>>),
        uri_template => maps:get(uri_template, Opts, <<>>),
        description => maps:get(description, Opts, <<>>),
        mime_type => maps:get(mime_type, Opts, <<"text/plain">>)
    },
    Merged = maps:merge(Base, opt_field(cache_ttl_ms, Opts)),
    add_metadata(maps:merge(Merged, opt_field(annotations, Opts)), Opts);
build_handler(completion, Module, Function, _Opts) ->
    %% Completion handlers are arity 2: (PartialValue, Ctx) ->
    %%   {ok, [Suggestion]} | {ok, [Suggestion], #{has_more => true}}.
    #{module => Module, function => Function}.

%% A value past `?MCP_MAX_TIMEOUT' would crash the wait on every call.
tool_timeout_opt(Opts) ->
    case maps:find(timeout, Opts) of
        error -> {ok, #{}};
        {ok, infinity} -> {ok, #{timeout => ?MCP_MAX_TIMEOUT}};
        {ok, T} when is_integer(T), T > 0, T =< ?MCP_MAX_TIMEOUT -> {ok, #{timeout => T}};
        {ok, Bad} -> {error, {invalid_timeout, Bad}}
    end.

build_tool(Module, Function, Opts, InputSchema, Extra) ->
    %% An invalid `x-mcp-header' annotation makes the whole tool
    %% definition invalid, so it fails registration rather than every
    %% later call. Scanning once here also keeps the per-request
    %% validation off the schema-walking path.
    case barrel_mcp_headers:scan_header_params(InputSchema) of
        {error, Reason} ->
            {error, {invalid_input_schema, Reason}};
        {ok, HeaderParams} ->
            Base = #{
                module => Module,
                function => Function,
                description => maps:get(description, Opts, <<>>),
                input_schema => InputSchema,
                header_params => HeaderParams,
                validate_input => maps:get(validate_input, Opts, false),
                task_support => task_support_opt(Opts),
                validate_output => maps:get(validate_output, Opts, false)
            },
            Merged = maps:merge(Base, opt_field(output_schema, Opts)),
            Merged1 = maps:merge(Merged, opt_field(annotations, Opts)),
            Merged2 = maps:merge(Merged1, opt_field(task_provider, Opts)),
            %% Kept as given, `undefined' included: it is the caller's term.
            Merged3 = maps:merge(Merged2, maps:with([data], Opts)),
            add_metadata(maps:merge(Merged3, Extra), Opts)
    end.

%% @doc A registered tool's `taskSupport'; `forbidden' for a tool that
%% does not exist, so a call falls through to the not-found path.
-spec task_support(reg_name()) -> forbidden | optional | required.
task_support(Name) ->
    task_support(Name, undefined).

%% @doc As {@link task_support/1} for the caller behind `Ctx': a tool it
%% may not call is `forbidden', so a hidden tool that requires a task
%% cannot be told apart from an unknown one by the error it gets.
-spec task_support(reg_name(), map() | undefined) -> forbidden | optional | required.
task_support(Name, Ctx) ->
    case find(tool, Name, Ctx) of
        {ok, Handler} -> maps:get(task_support, Handler, forbidden);
        error -> forbidden
    end.

%% @doc The module hosting a tool's tasks, if it declared one.
-spec task_provider(reg_name()) -> module() | undefined.
task_provider(Name) ->
    task_provider(Name, undefined).

%% @doc As {@link task_provider/1} for the caller behind `Ctx'.
-spec task_provider(reg_name(), map() | undefined) -> module() | undefined.
task_provider(Name, Ctx) ->
    case find(tool, Name, Ctx) of
        {ok, Handler} -> maps:get(task_provider, Handler, undefined);
        error -> undefined
    end.

%% @doc Every module a registered tool names as its task provider.
-spec task_providers() -> [module()].
task_providers() ->
    lists:usort([M || {_, #{task_provider := M}} <- all(tool), is_atom(M)]).

%% `task_support' is the extension's vocabulary (ToolExecution.taskSupport):
%% `forbidden' (default), `optional' or `required'. `long_running => true'
%% is the older spelling of `optional'.
task_support_opt(Opts) ->
    case maps:get(task_support, Opts, undefined) of
        undefined ->
            case maps:get(long_running, Opts, false) of
                true -> optional;
                _ -> forbidden
            end;
        Level when Level =:= forbidden; Level =:= optional; Level =:= required ->
            Level;
        <<"optional">> ->
            optional;
        <<"required">> ->
            required;
        _ ->
            forbidden
    end.

%% `inputSchema' is object rooted in every revision. `outputSchema' is
%% accepted with any root: registration happens before any revision is
%% negotiated, and what a given revision can render is decided when the
%% tool is listed.
%%
%% A tool that validates keeps the compiled schema as its validator.
check_schemas(InputSchema, Opts) ->
    case check_schema(input_schema, InputSchema) of
        {error, _} = Err ->
            Err;
        {ok, Input} ->
            case {object_rooted(InputSchema), maps:find(output_schema, Opts)} of
                {false, _} ->
                    {error, {invalid_input_schema, not_object_rooted}};
                {true, error} ->
                    {ok, validators(Opts, Input, undefined)};
                {true, {ok, OutputSchema}} ->
                    case check_schema(output_schema, OutputSchema) of
                        {ok, Output} -> {ok, validators(Opts, Input, Output)};
                        {error, _} = Err -> Err
                    end
            end
    end.

validators(Opts, Input, Output) ->
    In =
        case maps:get(validate_input, Opts, false) of
            true -> #{input_validator => Input};
            _ -> #{}
        end,
    case {maps:get(validate_output, Opts, false), Output} of
        {true, Compiled} when Compiled =/= undefined -> In#{output_validator => Compiled};
        _ -> In
    end.

check_schema(Which, Schema) ->
    Normalised = normalize_schema(Schema),
    case barrel_mcp_jsonschema:validate_schema(Normalised) of
        {error, Errors} ->
            {error, {list_to_atom("invalid_" ++ atom_to_list(Which)), Errors}};
        ok ->
            case barrel_mcp_jsonschema:compile(Normalised) of
                {ok, Compiled} ->
                    {ok, Compiled};
                {error, Reason} ->
                    {error, {list_to_atom("invalid_" ++ atom_to_list(Which)), Reason}}
            end
    end.

object_rooted(Schema) when is_map(Schema) ->
    case type_of(Schema) of
        undefined -> true;
        Type -> Type =:= <<"object">>
    end;
object_rooted(_Schema) ->
    false.

type_of(Schema) ->
    case maps:get(<<"type">>, Schema, maps:get(type, Schema, undefined)) of
        T when is_binary(T) -> T;
        T when is_atom(T), T =/= undefined -> atom_to_binary(T, utf8);
        _ -> undefined
    end.

%% Handlers may be registered with atom keys, which the validator does
%% not speak. Only the shape is normalised; values pass through.
normalize_schema(Map) when is_map(Map) ->
    maps:fold(
        fun(K, V, Acc) -> Acc#{to_key(K) => normalize_schema(V)} end,
        #{},
        Map
    );
normalize_schema(List) when is_list(List) ->
    [normalize_schema(V) || V <- List];
normalize_schema(Other) ->
    Other.

to_key(K) when is_atom(K) -> atom_to_binary(K, utf8);
to_key(K) -> K.

add_metadata(Handler, Opts) ->
    Handler1 =
        case maps:get(title, Opts, undefined) of
            undefined -> Handler;
            T -> Handler#{title => T}
        end,
    case maps:get(icons, Opts, undefined) of
        undefined -> Handler1;
        I -> Handler1#{icons => I}
    end.

opt_field(Key, Opts) ->
    case maps:get(Key, Opts, undefined) of
        undefined -> #{};
        V -> #{Key => V}
    end.

%% @doc The `Mcp-Param-{Name}' headers the shared tools ask clients to
%% send, lowercased. Used by the transport to build
%% `Access-Control-Allow-Headers'.
-spec param_header_names() -> [binary()].
param_header_names() ->
    param_header_names(undefined).

%% @doc As {@link param_header_names/0} for a listener of `Scope': the
%% shared tools' headers and that scope's, never another scope's.
-spec param_header_names(scope() | undefined) -> [binary()].
param_header_names(Scope) ->
    {_, Meta} = snapshot(),
    ByScope = maps:get(param_headers, Meta, #{}),
    Shared = maps:get(undefined, ByScope, []),
    case Scope of
        undefined -> Shared;
        _ -> lists:usort(Shared ++ maps:get(Scope, ByScope, []))
    end.

snapshot() ->
    persistent_term:get(?REGISTRY_KEY, {#{}, #{}}).

%% One `put' rather than two: each one scans every process in the node
%% for references into the literal area, and this runs on every
%% registration.
sync_persistent_term() ->
    Handlers = ets:foldl(
        fun({Key, Handler}, Acc) ->
            Acc#{Key => Handler}
        end,
        #{},
        ?REGISTRY_TABLE
    ),
    Meta = #{param_headers => collect_param_headers(Handlers), index => index(Handlers)},
    persistent_term:put(?REGISTRY_KEY, {Handlers, Meta}).

%% Registry names by type and scope (`undefined' for the shared ones),
%% so a listing reads its own entries and not every one in the node.
index(Handlers) ->
    maps:fold(
        fun({Type, Name}, _Handler, Acc) ->
            Key = {Type, scope_of_name(Name)},
            Acc#{Key => [Name | maps:get(Key, Acc, [])]}
        end,
        #{},
        Handlers
    ).

scope_of_name({Scope, _}) -> Scope;
scope_of_name(_Name) -> undefined.

%% The `Mcp-Param-{Name}' headers the tools of each scope (`undefined'
%% for the shared ones) ask a client to send. Cached alongside the
%% registry because CORS needs it on every response and
%% `Access-Control-Allow-Headers' cannot express a prefix.
collect_param_headers(Handlers) ->
    ByScope = maps:fold(
        fun
            ({tool, Name}, Handler, Acc) ->
                Scope = scope_of_name(Name),
                Names = [N || {N, _Path} <- maps:get(header_params, Handler, [])],
                Acc#{Scope => Names ++ maps:get(Scope, Acc, [])};
            (_Key, _Handler, Acc) ->
                Acc
        end,
        #{},
        Handlers
    ),
    #{
        Scope => lists:usort([<<"mcp-param-", (string:lowercase(N))/binary>> || N <- Names])
     || Scope := Names <- ByScope
    }.
