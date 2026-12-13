%%%-------------------------------------------------------------------
%%% @author Benoit Chesneau
%%% @copyright 2024-2026 Benoit Chesneau
%%% @doc Simple HTTP transport for MCP (POST/OPTIONS, no sessions/SSE).
%%%
%%% A minimal JSON-RPC-over-HTTP transport on the built-in h1/h2
%%% server ({@link barrel_mcp_http_listener}). For the full
%%% Streamable HTTP transport (sessions, SSE, async tools) use
%%% {@link barrel_mcp_http_stream}.
%%%
%%% == Authentication Options ==
%%%
%%% The `auth' option is a map with `provider', `provider_opts' and
%%% `required_scopes'. See {@link barrel_mcp_auth}.
%%% @end
%%%-------------------------------------------------------------------
-module(barrel_mcp_http).

-export([start/1, stop/0, stop/1]).

-define(HTTP_LISTENER, barrel_mcp_http_simple_listener).

%%====================================================================
%% API
%%====================================================================

%% @doc Start the simple HTTP server for MCP.
%%
%% Same security defaults as {@link barrel_mcp_http_stream}: binds to
%% `127.0.0.1' by default, requires explicit `allowed_origins' for
%% non-loopback binds, and refuses an auth provider on a non-loopback
%% bind without `ssl' unless `tls_terminated_upstream => true'.
%% `name' and `scope' are as for {@link barrel_mcp_http_stream:start/1}.
-spec start(map()) -> {ok, pid()} | {error, term()}.
start(#{name := Name}) when not is_atom(Name); Name =:= undefined ->
    {error, {invalid_name, Name}};
start(#{scope := Scope} = Opts) ->
    case barrel_mcp_registry:valid_scope(Scope) of
        true -> start_checked(Opts);
        false -> {error, {invalid_scope, Scope}}
    end;
start(Opts) ->
    start_checked(Opts).

start_checked(Opts) ->
    Port = maps:get(port, Opts, 9090),
    Ip = maps:get(ip, Opts, {127, 0, 0, 1}),
    Loopback = barrel_mcp_http_engine:is_loopback(Ip),
    case
        barrel_mcp_http_engine:resolve_allowed_origins(
            Loopback, maps:get(allowed_origins, Opts, undefined)
        )
    of
        {error, _} = Err ->
            Err;
        {ok, AllowedOrigins} ->
            case barrel_mcp_http_engine:init_auth(maps:get(auth, Opts, #{})) of
                {ok, AuthConfig0} ->
                    case
                        barrel_mcp_http_engine:check_cleartext_auth(
                            Ip, Loopback, normalize_ssl(Opts), AuthConfig0, Opts
                        )
                    of
                        ok ->
                            start_listener(Opts, Port, Ip, Loopback, AllowedOrigins, AuthConfig0);
                        {error, _} = Err ->
                            Err
                    end;
                {error, _} = Err ->
                    Err
            end
    end.

start_listener(Opts, Port, Ip, Loopback, AllowedOrigins, AuthConfig0) ->
    AllowMissing = maps:get(allow_missing_origin, Opts, Loopback),
    ResourceMetadata = barrel_mcp_http_engine:normalize_resource_metadata(
        maps:get(resource_metadata, Opts, undefined)
    ),
    AuthConfig = barrel_mcp_http_engine:inject_resource_metadata_url(
        AuthConfig0, ResourceMetadata
    ),
    EngineConfig = maps:merge(
        #{
            mode => simple,
            auth_config => AuthConfig,
            allowed_origins => AllowedOrigins,
            allow_missing_origin => AllowMissing,
            resource_metadata => ResourceMetadata
        },
        maps:with([scope], Opts)
    ),
    ListenOpts = maps:merge(
        #{port => Port, ip => Ip, ssl => normalize_ssl(Opts)},
        maps:with([max_connections, acceptors, max_requests, max_body_bytes, body_timeout_ms], Opts)
    ),
    barrel_mcp_listener_sup:start_listener(
        maps:get(name, Opts, ?HTTP_LISTENER), ListenOpts, EngineConfig
    ).

%% @doc Stop the simple HTTP server started without a `name'.
-spec stop() -> ok | {error, not_found}.
stop() ->
    stop(?HTTP_LISTENER).

%% @doc Stop the simple HTTP server started as `Name'.
-spec stop(atom()) -> ok | {error, not_found}.
stop(Name) when is_atom(Name) ->
    barrel_mcp_listener_sup:stop_listener(Name).

normalize_ssl(Opts) ->
    case maps:get(ssl, Opts, undefined) of
        #{certfile := _, keyfile := _} = Ssl -> Ssl;
        _ -> undefined
    end.
