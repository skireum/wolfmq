-module(wolfmq_watchdog).
-behaviour(gen_server).

%% Reports tasks that run longer than the `long_task_warning` threshold
%% (application env, seconds, default 30; 0 turns it off): one warning
%% with the queue, the task, the worker's stack and memory once the
%% threshold passes, and again every threshold while it keeps running.
%%
%% The worker arms a plain BIF timer aimed at this process when a task
%% starts and cancels it when the task ends, so a task that finishes in
%% time costs a timer and no message.

%% API
-export([start_link/0]).
-export([threshold/0]).
-export([watch/4, unwatch/1]).

%% gen_server callbacks
-export([init/1, terminate/2]).
-export([handle_call/3, handle_cast/2, handle_info/2]).
-export([code_change/3]).

-define(DEFAULT_THRESHOLD_S, 30).

%% API
start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

threshold() ->
    case application:get_env(wolfmq, long_task_warning, ?DEFAULT_THRESHOLD_S) of
        Seconds when is_integer(Seconds), Seconds > 0 -> timer:seconds(Seconds);
        _ -> undefined
    end.

%% Called by the worker, on itself, around one task.
watch(undefined, _QueueId, _Task, _Started) ->
    undefined;
watch(Threshold, QueueId, Task, Started) ->
    erlang:send_after(Threshold, ?MODULE, {long_task, self(), QueueId, Task, Started, Threshold}).

unwatch(undefined) ->
    ok;
unwatch(TimerRef) ->
    erlang:cancel_timer(TimerRef, [{async, true}, {info, false}]).

%% gen_server callbacks
init([]) ->
    {ok, undefined}.

terminate(_Reason, _State) ->
    ok.

handle_call(_Request, _From, State) ->
    {reply, ignore, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info({long_task, Pid, QueueId, Task, Started, Threshold} = Alarm, State) ->
    %% The task may have ended while the alarm was in flight: only report
    %% if the worker is still on the very task this alarm was armed for.
    case still_running(Pid, Started) of
        true ->
            ok = report(Pid, QueueId, Task, Started),
            _ = erlang:send_after(Threshold, self(), Alarm);
        false ->
            ok
    end,
    {noreply, State};
handle_info(_Info, State) ->
    {noreply, State}.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

%% internal
still_running(Pid, Started) ->
    case erlang:process_info(Pid, dictionary) of
        {dictionary, Dict} ->
            proplists:get_value('$wolfmq_task_started', Dict) =:= Started;
        undefined ->
            false
    end.

report(Pid, QueueId, Task, Started) ->
    Elapsed = (erlang:system_time(millisecond) - Started) div 1000,
    case erlang:process_info(Pid, [current_stacktrace, memory, binary, message_queue_len]) of
        [{current_stacktrace, Stack}, {memory, Memory}, {binary, Bins}, {message_queue_len, QLen}] ->
            BinBytes = lists:sum([Size || {_, Size, _} <- Bins]),
            logger:warning(
                "wolfmq task running for ~b s: queue ~0p, task ~0p, worker ~p "
                "(memory ~b B, refc binaries ~b B, mailbox ~b), stack ~0p",
                [Elapsed, QueueId, Task, Pid, Memory, BinBytes, QLen, Stack]);
        undefined ->
            ok
    end.
