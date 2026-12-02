%%% @doc Import verified AO token payments into a local HyperBEAM payment
%%% ledger. This device expects production AO token transfers of the form:
%%%
%%%     Action=Transfer, Recipient=node-deposit-address, Quantity=raw-units
%%%
%%% It verifies the resulting `Debit-Notice' and `Credit-Notice' from AO
%%% mainnet state before scheduling a local `Credit-Notice' into the configured
%%% ledger process.
-module(dev_aopayment).
-implements(<<"ao-payment@1.13">>).
-export([device_info/0, ingest/3, verify/3, withdraw/3, balance/3, charge/3,
    settle/3, start/3]).
-include_lib("hb/include/hb.hrl").

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").
-endif.

-define(DEFAULT_AO_TOKEN, <<"0syT13r0s0tgPmIed95bJnuSqaD29HQNN8D3ElLSrsc">>).
-define(DEFAULT_MAINNET_URL, <<"https://state.forward.computer">>).
-define(DEFAULT_SUBMIT_URL, <<"https://mu.ao-testnet.xyz">>).
-define(HTTP_TIMEOUT_MS, 30000).
-define(DEFAULT_SETTLEMENT_TIMEOUT_MS, 300000).
-define(DEFAULT_SETTLEMENT_POLL_MS, 3000).
-define(DEFAULT_RESERVATION_TTL_MS, 3600000).
-define(LEDGER_READ_ATTEMPTS, 3).
-define(LEDGER_READ_RETRY_MS, 10).
-define(STATE_TERM_TAG, dev_aopayment_state_v1).
-define(DEFERRED_TABLE, dev_aopayment_deferred).

%% @doc Public AO payment operations exposed to the resolver.
device_info() ->
    #{exports => [<<"ingest">>, <<"verify">>, <<"withdraw">>,
        <<"balance">>, <<"charge">>, <<"settle">>, <<"start">>]}.

%% @doc Verify and import an AO token payment into the local ledger.
ingest(Base, Req, NodeMsg) ->
    %% Refuse malformed settlement settings before anything is scheduled.
    _ = {settlement_timeout_ms(NodeMsg), settlement_poll_ms(NodeMsg)},
    case verify(Base, Req, NodeMsg) of
        {ok, Payment} ->
            PaymentKey = payment_key(Payment),
            Ingested = with_payment_lock(
                PaymentKey,
                fun() -> ingest_verified_payment(PaymentKey, Payment, NodeMsg) end
            ),
            deferred_forget_balances(),
            Ingested;
        Error ->
            Error
    end.

ingest_verified_payment(PaymentKey, Payment, NodeMsg) ->
    case load_import(PaymentKey, NodeMsg) of
        {ok, Existing} ->
            case payment_status(Existing) of
                <<"prepared">> ->
                    settle_import(PaymentKey, Existing, NodeMsg);
                <<"scheduled">> ->
                    settle_import(PaymentKey, Existing, NodeMsg);
                <<"imported">> ->
                    {ok, Existing#{ <<"status">> => <<"already-imported">> }};
                <<"already-imported">> ->
                    {ok, Existing};
                _ ->
                    {ok, Existing#{ <<"status">> => <<"already-imported">> }}
            end;
        not_found ->
            case prepare_payment_import(Payment, NodeMsg) of
                {ok, PendingPayment} ->
                    case commit_intent(
                        store_import(PaymentKey, PendingPayment, NodeMsg),
                        NodeMsg
                    ) of
                        ok ->
                            schedule_new_import(
                                PaymentKey,
                                PendingPayment,
                                NodeMsg
                            );
                        {error, Reason} ->
                            payment_import_error(
                                500,
                                <<"Unable to persist AO payment import before scheduling.">>,
                                Reason
                            )
                    end;
                Error ->
                    Error
            end;
        {error, Reason} ->
            payment_import_error(
                500,
                <<"Unable to read AO payment import state.">>,
                Reason
            )
    end.

%% @doc Submit a real AO transfer from the node wallet to the configured
%% beneficiary. This is guarded by either a boot-generated secret or a verified
%% operator-signed request so the route is not an arbitrary signing endpoint
%% when exposed over HTTP. A signed withdrawal is read only from the keys its
%% commitments cover, and every withdrawal names its own `withdraw-id'.
withdraw(Base, Req, NodeMsg) ->
    case validate_withdrawal(Base, Req, NodeMsg) of
        {ok, Withdrawal} ->
            Key = withdrawal_key(Withdrawal),
            with_withdrawal_lock(
                Key,
                fun() -> submit_and_store_withdrawal(Key, Withdrawal, NodeMsg) end
            );
        Error ->
            Error
    end.

%% @doc P4 ledger API: read the requester or explicit target balance from the
%% configured local AO payment ledger.
balance(Base, Req, NodeMsg) ->
    case {ledger_path(Base, NodeMsg), balance_target(Req, NodeMsg)} of
        {undefined, _} ->
            payment_import_error(
                500,
                <<"Missing AO payment ledger path.">>,
                missing_ledger_path
            );
        {_, undefined} ->
            {ok, 0};
        {LedgerPath, Target} ->
            case deferred_interval(NodeMsg) of
                0 ->
                    balance_with_reservation(Base, LedgerPath, Target, Req, NodeMsg);
                _ ->
                    deferred_balance(Base, LedgerPath, Target, Req, NodeMsg)
            end
    end.

%% @doc P4 ledger API: apply a node-signed p4 charge to the local AO payment
%% ledger process.
charge(Base, Req, NodeMsg) ->
    case ledger_path(Base, NodeMsg) of
        undefined ->
            payment_import_error(
                500,
                <<"Missing AO payment ledger path.">>,
                missing_ledger_path
            );
        LedgerPath ->
            case {validate_charge_request(Base, Req, NodeMsg),
                    deferred_interval(NodeMsg)} of
                {{ok, Account, Recipient, Quantity}, Interval} when Interval > 0 ->
                    case auto_withdraw_enabled(Base, NodeMsg) of
                        true ->
                            payment_import_error(
                                500,
                                <<"Deferred settlement does not pay out per charge.">>,
                                auto_withdraw_with_deferred_settlement
                            );
                        false ->
                            deferred_charge(
                                LedgerPath, Account, Recipient, Quantity, Req, NodeMsg
                            )
                    end;
                {{ok, Account, Recipient, Quantity}, _} ->
                    Charged = with_account_lock(
                        LedgerPath,
                        Account,
                        fun() ->
                            charge_locked(
                                Base,
                                Req,
                                LedgerPath,
                                Account,
                                Recipient,
                                Quantity,
                                NodeMsg
                            )
                        end
                    ),
                    %% The account lock covers ledger accounting only.
                    submit_owed_payout(Charged, NodeMsg);
                {Error, _} ->
                    Error
            end
    end.

charge_locked(Base, Req, LedgerPath, Account, Recipient, Quantity, NodeMsg) ->
    LedgerOpts = ledger_resolve_opts(NodeMsg),
    Request = direct_get(<<"request">>, Req),
    ReservationKey = request_key(Request, NodeMsg),
    case reservation_for(Account, ReservationKey, NodeMsg) of
        {error, _} = Error ->
            Error;
        {ok, Reservation, ReservationState} ->
            Reserved = hb_maps:get(<<"amount">>, Reservation, 0, NodeMsg),
            %% The hold bounded admission against p4's estimate. The request
            %% has run, so it owes its measured price; any part above the hold
            %% is paid only from credit that no other live hold guarantees.
            Required =
                case Quantity =< Reserved of
                    true -> Quantity;
                    false -> Quantity + reserved_total(ReservationState) - Reserved
                end,
            charge_sufficient_balance(
                Base,
                Req,
                LedgerPath,
                Account,
                Recipient,
                Quantity,
                Required,
                ReservationKey,
                ReservationState,
                LedgerOpts,
                NodeMsg
            );
        {terminal, #{ <<"status">> := <<"charged">> } = Reservation, _State} ->
            case prepared_charge_matches(Reservation, Req, Account, Quantity, NodeMsg) of
                true ->
                    finish_reserved_charge(
                        Reservation, Account, ReservationKey,
                        {ok, #{
                            <<"status">> => <<"already-charged">>,
                            <<"quantity">> => Quantity
                        }}, NodeMsg
                    );
                false ->
                    withdraw_error(
                        409,
                        <<"AO payment charge conflicts with the completed reservation.">>
                    )
            end;
        {terminal, #{ <<"status">> := <<"charging">> } = Reservation, State} ->
            resume_prepared_charge(
                Req,
                LedgerPath,
                Account,
                Recipient,
                Quantity,
                ReservationKey,
                Reservation,
                State,
                NodeMsg
            );
        {terminal, #{ <<"status">> := <<"released">> }, _State} ->
            withdraw_error(409, <<"AO payment reservation was already released.">>);
        not_found ->
            case reservation_amount(Base, NodeMsg) > 0 of
                true ->
                    withdraw_error(402, <<"AO payment charge has no active reservation.">>);
                false ->
                    charge_sufficient_balance(
                        Base,
                        Req,
                        LedgerPath,
                        Account,
                        Recipient,
                        Quantity,
                        Quantity,
                        undefined,
                        undefined,
                        LedgerOpts,
                        NodeMsg
                    )
            end
    end.

charge_sufficient_balance(
    Base,
    Req,
    LedgerPath,
    Account,
    Recipient,
    Quantity,
    Required,
    ReservationKey,
    ReservationState,
    LedgerOpts,
    NodeMsg
) ->
    case read_p4_ledger_balance_at(LedgerPath, Account, LedgerOpts) of
        {ok, PayerBalance} when PayerBalance >= Required ->
            apply_reserved_charge(
                Base,
                Req,
                LedgerPath,
                Account,
                Recipient,
                Quantity,
                ReservationKey,
                ReservationState,
                LedgerOpts,
                PayerBalance,
                NodeMsg
            );
        {ok, Balance} ->
            %% p4 charges only after execution, so this request ran unpaid.
            ?event(payment,
                {executed_request_unpaid,
                    {account, Account},
                    {price, Quantity},
                    {required, Required},
                    {balance, Balance}
                }
            ),
            {error, #{
                <<"status">> => 402,
                <<"body">> => <<"Insufficient funds">>,
                <<"balance">> => Balance,
                <<"price">> => Quantity,
                <<"required">> => Required
            }};
        Error ->
            Error
    end.

apply_reserved_charge(
    Base,
    Req,
    LedgerPath,
    Account,
    Recipient,
    Quantity,
    undefined,
    _ReservationState,
    _LedgerOpts,
    _PayerBalance,
    NodeMsg
) ->
    apply_charge(Base, Req, LedgerPath, Account, Recipient, Quantity, NodeMsg);
apply_reserved_charge(
    Base,
    Req,
    LedgerPath,
    Account,
    Recipient,
    Quantity,
    ReservationKey,
    ReservationState,
    LedgerOpts,
    PayerBalance,
    NodeMsg
) ->
    case read_p4_ledger_balance_at(LedgerPath, Recipient, LedgerOpts) of
        {ok, RecipientBalance} ->
            case ledger_charge_request(Req, NodeMsg) of
                {ok, LedgerCharge} ->
                    case mark_reservation_charging(
                        Account,
                        Recipient,
                        Quantity,
                        ReservationKey,
                        LedgerCharge,
                        PayerBalance,
                        RecipientBalance,
                        with_ledger_slot_before(
                            LedgerPath, ReservationKey, ReservationState, LedgerOpts
                        ),
                        NodeMsg
                    ) of
                        {ok, ChargingState} ->
                            complete_prepared_charge(
                                Base,
                                LedgerPath,
                                Account,
                                Quantity,
                                ReservationKey,
                                LedgerCharge,
                                ChargingState,
                                NodeMsg
                            );
                        {error, Reason} ->
                            payment_import_error(
                                500,
                                <<"Unable to prepare AO payment charge intent.">>,
                                Reason
                            )
                    end;
                Error ->
                    Error
            end;
        Error ->
            Error
    end.

resume_prepared_charge(
    Req,
    LedgerPath,
    Account,
    Recipient,
    Quantity,
    ReservationKey,
    Reservation,
    State,
    NodeMsg
) ->
    case prepared_charge_matches(Reservation, Req, Account, Quantity, NodeMsg) of
        true ->
            reconcile_prepared_charge(
                LedgerPath,
                Account,
                Recipient,
                Quantity,
                ReservationKey,
                Reservation,
                State,
                NodeMsg
            );
        false ->
            withdraw_error(
                409,
                <<"AO payment charge conflicts with the in-flight reservation.">>
            )
    end.

reconcile_prepared_charge(
    LedgerPath,
    Account,
    Recipient,
    Quantity,
    ReservationKey,
    Reservation,
    State,
    NodeMsg
) ->
    case charge_was_applied(
        LedgerPath,
        Account,
        Recipient,
        Quantity,
        Reservation,
        NodeMsg
    ) of
        {ok, _Slot} ->
            case consume_reservation(
                Account,
                ReservationKey,
                Quantity,
                State,
                NodeMsg
            ) of
                ok ->
                    finish_reserved_charge(
                        maps:get(ReservationKey, State), Account, ReservationKey,
                        {ok, #{
                            <<"status">> => <<"already-charged">>,
                            <<"quantity">> => Quantity
                        }}, NodeMsg
                    );
                {error, Reason} ->
                    payment_import_error(
                        500,
                        <<"Reconciled charge state could not be committed.">>,
                        Reason
                    )
            end;
        {error, Reason} ->
            {error, #{
                <<"status">> => 503,
                <<"body">> =>
                    <<"AO payment charge outcome is uncertain; automatic resubmission is disabled.">>,
                <<"reason">> => format_reason(Reason)
            }}
    end.

%% @doc Prove from the ledger's own history that this reservation's exact
%% signed charge debited the payer. The ledger's scheduler assigned the
%% persisted charge message one slot, and the process cached its state at
%% every slot, so only the balance change across that slot belongs to this
%% charge. Current balances include every other charge and credit, so they
%% are never evidence. This mirrors verify/3, which proves an AO payment from
%% the token process's schedule and its per-slot compute result.
charge_was_applied(LedgerPath, Account, Recipient, Quantity, Reservation, NodeMsg) ->
    charge_was_applied(
        LedgerPath, Account, Recipient, Quantity, Reservation, undefined, NodeMsg
    ).

%% @doc As above, with the slot from the ledger's own reply to this charge's
%% push when there is one. The reply names a slot, not a message, so the
%% schedule is read from that slot: only a slot whose assignment carries this
%% charge's signed ID is used.
charge_was_applied(LedgerPath, Account, Recipient, Quantity, Reservation, PushedSlot, NodeMsg) ->
    Opts = ledger_resolve_opts(NodeMsg),
    LedgerCharge = hb_maps:get(<<"ledger-charge">>, Reservation, undefined, NodeMsg),
    From = hb_maps:get(<<"ledger-slot-before">>, Reservation, -1, NodeMsg) + 1,
    case {Account =/= Recipient, is_map(LedgerCharge)} of
        {false, _} ->
            {error, self_charge_cannot_be_proven};
        {true, false} ->
            {error, missing_ledger_charge};
        {true, true} ->
            ChargeID = hb_util:human_id(hb_message:id(LedgerCharge, signed, Opts)),
            Start = case PushedSlot of
                undefined -> From;
                _ -> PushedSlot
            end,
            case ledger_charge_slot(LedgerPath, ChargeID, Start, Opts) of
                {ok, Slot} ->
                    case {
                        ledger_balances_at_slot(LedgerPath, [Account, Recipient], Slot - 1, Opts),
                        ledger_balances_at_slot(LedgerPath, [Account, Recipient], Slot, Opts)
                    } of
                        {{ok, [PayerBefore, RecipientBefore]}, {ok, [PayerAfter, RecipientAfter]}}
                                when PayerAfter =:= PayerBefore - Quantity,
                                    RecipientAfter =:= RecipientBefore + Quantity ->
                            {ok, Slot};
                        {{ok, _}, {ok, _}} ->
                            {error, {ledger_charge_not_applied, ChargeID, Slot}};
                        {{ok, _}, Error} ->
                            Error;
                        {Error, _} ->
                            Error
                    end;
                Error ->
                    Error
            end
    end.

%% @doc Find the slot the ledger's scheduler assigned to the charge message,
%% reading the ledger's schedule forward from `From' one page at a time.
ledger_charge_slot(LedgerPath, ChargeID, From, Opts) ->
    LedgerRoute = normalize_route(LedgerPath),
    SchedulePath =
        <<LedgerRoute/binary, "/schedule&from=", (hb_util:bin(From))/binary>>,
    try hb_ao:resolve(#{ <<"path">> => SchedulePath }, Opts) of
        {ok, Schedule} ->
            Assignments = hb_ao:get(<<"assignments">>, Schedule, #{}, Opts),
            Page = lists:sort([
                {Slot, Key}
             || Key <- hb_maps:keys(Assignments, Opts),
                Slot <- [schedule_slot(Key)],
                Slot =/= undefined
            ]),
            case [
                Slot
             || {Slot, Key} <- Page,
                assignment_message_id(hb_ao:get(Key, Assignments, Opts), Opts) =:= ChargeID
            ] of
                [Slot | _] ->
                    {ok, Slot};
                [] when Page =:= [] ->
                    {error, {ledger_charge_not_scheduled, ChargeID}};
                [] ->
                    {LastSlot, _} = lists:last(Page),
                    ledger_charge_slot(LedgerPath, ChargeID, LastSlot + 1, Opts)
            end;
        {error, Reason} ->
            {error, {ledger_schedule_unavailable, Reason}}
    catch
        Class:CatchReason -> {error, {ledger_schedule_unavailable, {Class, CatchReason}}}
    end.

schedule_slot(Key) ->
    try hb_util:int(Key) of
        Slot when Slot >= 0 -> Slot;
        _ -> undefined
    catch
        _:_ -> undefined
    end.

assignment_message_id(Assignment, Opts) ->
    try hb_util:human_id(
        hb_message:id(hb_ao:get(<<"body">>, Assignment, Opts), signed, Opts)
    )
    catch
        _:_ -> undefined
    end.

%% @doc Read balances from the state the ledger process cached for one slot.
%% A failed read is retried as read_p4_ledger_balance_at/4 retries one.
ledger_balances_at_slot(LedgerPath, Targets, Slot, Opts) ->
    ledger_balances_at_slot(
        LedgerPath, Targets, Slot, Opts, fun hb_ao:resolve/2, ?LEDGER_READ_ATTEMPTS
    ).

ledger_balances_at_slot(LedgerPath, Targets, Slot, Opts, ResolveFun, Attempts) ->
    case read_ledger_balances_at_slot(LedgerPath, Targets, Slot, Opts, ResolveFun) of
        {error, {ledger_state_unavailable, _, _}} when Attempts > 1 ->
            timer:sleep(?LEDGER_READ_RETRY_MS),
            ledger_balances_at_slot(
                LedgerPath, Targets, Slot, Opts, ResolveFun, Attempts - 1
            );
        Result ->
            Result
    end.

read_ledger_balances_at_slot(LedgerPath, Targets, Slot, Opts, ResolveFun) ->
    LedgerRoute = normalize_route(LedgerPath),
    StatePath =
        <<LedgerRoute/binary, "/compute&slot=", (hb_util:bin(Slot))/binary>>,
    try ResolveFun(#{ <<"path">> => StatePath }, Opts) of
        {ok, State} when is_map(State) ->
            Balances = hb_ao:get(<<"balance">>, State, #{}, Opts),
            lists:foldr(
                fun(Target, {ok, Acc}) ->
                        case normalize_balance(hb_ao:get(Target, Balances, 0, Opts)) of
                            {ok, Balance} -> {ok, [Balance | Acc]};
                            Error -> Error
                        end;
                    (_Target, Error) ->
                        Error
                end,
                {ok, []},
                Targets
            );
        Other ->
            {error, {ledger_state_unavailable, Slot, Other}}
    catch
        Class:Reason -> {error, {ledger_state_unavailable, Slot, {Class, Reason}}}
    end.

%% @doc Record the ledger's current slot in the reservation before its charge
%% is pushed: any assignment of that charge is later, which bounds the
%% schedule search when the charge's outcome must be proven. Best effort:
%% without it the proof searches from slot 0, as for records made before
%% this field existed.
with_ledger_slot_before(LedgerPath, Key, State, Opts) ->
    LedgerRoute = normalize_route(LedgerPath),
    try
        {ok, RawSlot} =
            hb_ao:resolve(#{ <<"path">> => <<LedgerRoute/binary, "/slot/current">> }, Opts),
        hb_util:int(RawSlot)
    of
        Slot ->
            State#{ Key => (maps:get(Key, State))#{ <<"ledger-slot-before">> => Slot } }
    catch
        Class:Reason ->
            ?event(warning,
                {ao_payment_ledger_slot_unavailable,
                    {ledger, LedgerRoute},
                    {reason, {Class, Reason}}
                }
            ),
            State
    end.

prepared_charge_matches(Reservation, Req, Account, Quantity, NodeMsg) ->
    LedgerCharge = hb_maps:get(
        <<"ledger-charge">>,
        Reservation,
        undefined,
        NodeMsg
    ),
    RequestedRecipient = normalize_target(direct_get(<<"recipient">>, Req)),
    try
        is_map(LedgerCharge)
            andalso hb_util:int(
                hb_maps:get(<<"quantity">>, Reservation, undefined, NodeMsg)
            ) =:= Quantity
            andalso normalize_target(direct_get(<<"account">>, LedgerCharge)) =:= Account
            andalso normalize_target(direct_get(<<"recipient">>, LedgerCharge)) =:=
                RequestedRecipient
            andalso hb_util:int(direct_get(<<"quantity">>, LedgerCharge)) =:= Quantity
    catch
        _:_ -> false
    end.

complete_prepared_charge(
    Base,
    LedgerPath,
    Account,
    Quantity,
    ReservationKey,
    LedgerCharge,
    State,
    NodeMsg
) ->
    case apply_ledger_charge(Base, LedgerPath, LedgerCharge, NodeMsg) of
        {ok, PushReply} = Success ->
            case confirm_prepared_charge(
                Account, ReservationKey, Quantity, State, pushed_slot(PushReply), NodeMsg
            ) of
                ok -> finish_reserved_charge(
                    maps:get(ReservationKey, State), Account, ReservationKey, Success, NodeMsg
                );
                {error, {ledger_debit_not_confirmed, Reason}} ->
                    payment_import_error(
                        502,
                        <<"Local ledger did not confirm this charge's debit; the reservation is kept and nothing is paid.">>,
                        Reason
                    );
                {error, Reason} ->
                    payment_import_error(
                        500,
                        <<"Charge succeeded but reservation state could not be committed.">>,
                        Reason
                    )
            end;
        Error ->
            payment_import_error(
                503,
                <<"AO payment charge outcome is uncertain; automatic resubmission is disabled.">>,
                Error
            )
    end.

%% @doc A charge without a hold. As for a held charge, the push reply is not a
%% debit: the charge is answered paid only on confirm_charge_debit/6's proof.
%% Nothing is recorded either way.
apply_charge(Base, Req, LedgerPath, Account, Recipient, Quantity, NodeMsg) ->
    case auto_withdraw_enabled(Base, NodeMsg) of
        true ->
            unsafe_auto_withdraw_error();
        false ->
            case ledger_charge_request(Req, NodeMsg) of
                {ok, LedgerCharge} ->
                    apply_unheld_charge(
                        Base, LedgerPath, Account, Recipient, Quantity, LedgerCharge, NodeMsg
                    );
                Error ->
                    Error
            end
    end.

apply_unheld_charge(Base, LedgerPath, Account, Recipient, Quantity, LedgerCharge, NodeMsg) ->
    case apply_ledger_charge(Base, LedgerPath, LedgerCharge, NodeMsg) of
        {ok, PushReply} = Success ->
            case confirm_charge_debit(
                Account, Recipient, Quantity,
                #{ <<"ledger-charge">> => LedgerCharge },
                pushed_slot(PushReply), NodeMsg
            ) of
                ok -> Success;
                {error, {ledger_debit_not_confirmed, Reason}} ->
                    payment_import_error(
                        502,
                        <<"Local ledger did not confirm this charge's debit; nothing is paid.">>,
                        Reason
                    )
            end;
        Error ->
            Error
    end.

apply_ledger_charge(_Base, LedgerPath, LedgerCharge, NodeMsg) ->
    LedgerRoute = normalize_route(LedgerPath),
    LedgerOpts = ledger_resolve_opts(NodeMsg),
    hb_ao:resolve(
        #{
            <<"path">> => <<"(", LedgerRoute/binary, ")/push">>,
            <<"method">> => <<"POST">>,
            <<"body">> => LedgerCharge
        },
        LedgerOpts
    ).

unsafe_auto_withdraw_error() ->
    payment_import_error(
        500,
        <<"Automatic payout requires a positive reservation for a signed request.">>,
        unsafe_auto_withdraw_configuration
    ).

%% @doc Sign the charge for one ledger: its `target' is the ledger's signed
%% process ID, as the Credit-Notice's is. A ledger takes only a message that
%% names it, so no other ledger that trusts this node applies the charge.
%% Without that ID nothing is signed.
ledger_charge_request(Req, NodeMsg) ->
    Account = normalize_target(direct_get(<<"account">>, Req)),
    Recipient = normalize_target(direct_get(<<"recipient">>, Req)),
    Quantity = hb_util:int(direct_get(<<"quantity">>, Req)),
    case configured_payment_ledger(configured_ledger_path(NodeMsg), NodeMsg) of
        {ok, Ledger} when ?IS_ID(Ledger) ->
            {ok, hb_message:commit(
                #{
                    <<"target">> => Ledger,
                    <<"path">> => <<"charge">>,
                    <<"account">> => Account,
                    <<"recipient">> => Recipient,
                    <<"quantity">> => Quantity
                },
                wallet_opts(NodeMsg)
            )};
        Other ->
            {error, #{
                <<"status">> => 500,
                <<"body">> => <<"AO payment ledger identity is not available.">>,
                <<"reason">> => format_reason(Other)
            }}
    end.

with_account_lock(LedgerPath, Account, Fun) ->
    Lock = {{?MODULE, node(), normalize_route(LedgerPath), Account}, self()},
    case global:trans(Lock, Fun) of
        aborted ->
            payment_import_error(
                503,
                <<"Unable to acquire AO payment ledger charge lock.">>,
                charge_lock_aborted
            );
        Result ->
            Result
    end.

validate_charge_request(Base, Req, NodeMsg) ->
    Account = normalize_target(direct_get(<<"account">>, Req)),
    Recipient = normalize_target(direct_get(<<"recipient">>, Req)),
    Quantity0 = direct_get(<<"quantity">>, Req),
    Allowed = withdraw_authorized_signers(Base, NodeMsg),
    Signers = verified_message_signers(Req, NodeMsg),
    ChargeRecipients = configured_charge_recipients(NodeMsg),
    case {
        Account,
        Recipient,
        parse_positive_quantity(Quantity0),
        [Signer || Signer <- Signers, lists:member(Signer, Allowed)],
        lists:member(Recipient, ChargeRecipients),
        ChargeRecipients
    } of
        {undefined, _, _, _, _, _} ->
            withdraw_error(400, <<"AO payment charge is missing a single payer account.">>);
        {_, undefined, _, _, _, _} ->
            withdraw_error(400, <<"AO payment charge is missing a single recipient.">>);
        {_, _, {error, _}, _, _, _} ->
            withdraw_error(400, <<"AO payment charge has an invalid quantity.">>);
        {_, _, _, _, _, []} ->
            payment_import_error(
                500,
                <<"AO payment charge recipient is not configured.">>,
                missing_charge_recipient
            );
        {_, _, _, [], _, _} ->
            withdraw_error(403, <<"AO payment charge is not signed by the operator.">>);
        {_, _, _, _, false, _} ->
            withdraw_error(
                403,
                <<"AO payment charge recipient does not match configured p4 recipient.">>
            );
        {ValidAccount, ValidRecipient, {ok, Quantity}, [_ | _], true, _} ->
            {ok, ValidAccount, ValidRecipient, Quantity}
    end.

balance_with_reservation(Base, LedgerPath, Account, Req, NodeMsg) ->
    with_account_lock(
        LedgerPath,
        Account,
        fun() ->
            case read_p4_ledger_balance_at(
                LedgerPath,
                Account,
                ledger_resolve_opts(NodeMsg)
            ) of
                {ok, Balance} ->
                    reserve_balance(Base, Account, Balance, Req, NodeMsg);
                Error ->
                    Error
            end
        end
    ).

reserve_balance(Base, Account, Balance, Req, NodeMsg) ->
    case load_reservations(Account, NodeMsg) of
        {ok, State0} ->
            {State, StateChanged} = prune_expired_reservations(State0),
            Available = erlang:max(0, Balance - reserved_total(State)),
            case reservation_request(Account, Req, NodeMsg) of
                none ->
                    maybe_store_pruned_reservations(
                        Account,
                        State,
                        StateChanged,
                        {ok, Available},
                        NodeMsg
                    );
                {ok, Key} ->
                    reserve_request(
                        Base,
                        Account,
                        Key,
                        Available,
                        State,
                        StateChanged,
                        NodeMsg
                    );
                invalid ->
                    maybe_store_pruned_reservations(
                        Account,
                        State,
                        StateChanged,
                        {ok, 0},
                        NodeMsg
                    )
            end;
        {error, Reason} ->
            payment_import_error(
                500,
                <<"Unable to read AO payment reservation state.">>,
                Reason
            )
    end.

reserve_request(Base, Account, Key, Available, State, StateChanged, NodeMsg) ->
    case maps:find(Key, State) of
        {ok, #{ <<"status">> := <<"reserved">> }} ->
            maybe_store_pruned_reservations(
                Account,
                State,
                StateChanged,
                {ok, 0},
                NodeMsg
            );
        {ok, _Terminal} ->
            maybe_store_pruned_reservations(
                Account,
                State,
                StateChanged,
                {ok, 0},
                NodeMsg
            );
        error ->
            %% P4 must compare its quoted price with this numeric guarantee.
            %% A boolean true bypasses that check and admits work above the cap.
            Amount = min(Available, reservation_amount(Base, NodeMsg)),
            case Amount > 0 of
                true ->
                    Now = erlang:system_time(millisecond),
                    Entry = #{
                        <<"status">> => <<"reserved">>,
                        <<"amount">> => Amount,
                        <<"owner">> => list_to_binary(pid_to_list(self())),
                        <<"created-at">> => Now,
                        <<"expires-at">> => Now + reservation_ttl_ms(NodeMsg)
                    },
                    case store_reservations(Account, State#{ Key => Entry }, NodeMsg) of
                        ok -> {ok, Amount};
                        {error, Reason} ->
                            payment_import_error(
                                500,
                                <<"Unable to persist AO payment reservation.">>,
                                Reason
                            )
                    end;
                false ->
                    maybe_store_pruned_reservations(
                        Account,
                        State,
                        StateChanged,
                        {ok, 0},
                        NodeMsg
                    )
            end
    end.

reservation_request(Account, Req, NodeMsg) ->
    case normalize_target(direct_get(<<"target">>, Req)) of
        undefined ->
            %% p4@1.0's public balance handler nests the signed query but does
            %% not set an outer target. Only its priced request admission path
            %% supplies both target and request.
            none;
        Account ->
            reservation_request_for_target(Account, Req, NodeMsg);
        _OtherTarget ->
            invalid
    end.

reservation_request_for_target(Account, Req, NodeMsg) ->
    case direct_get(<<"request">>, Req) of
        Request when is_map(Request) ->
            case verified_message_signers(Request, NodeMsg) of
                [Account] ->
                    case request_key(Request, NodeMsg) of
                        undefined -> invalid;
                        Key -> {ok, Key}
                    end;
                _ ->
                    invalid
            end;
        _ ->
            invalid
    end.

request_key(undefined, _NodeMsg) ->
    undefined;
request_key({link, ID, _LinkOpts}, _NodeMsg) ->
    normalize_target(ID);
request_key(Request, NodeMsg) when is_map(Request) ->
    try hb_util:human_id(hb_message:id(Request, signed, NodeMsg))
    catch
        _:_ -> undefined
    end;
request_key(_, _NodeMsg) ->
    undefined.

reservation_for(_Account, undefined, _NodeMsg) ->
    not_found;
reservation_for(Account, Key, NodeMsg) ->
    case load_reservations(Account, NodeMsg) of
        {ok, State0} ->
            {State, Changed} = prune_expired_reservations(State0),
            case persist_pruned_reservations(Account, State, Changed, NodeMsg) of
                ok ->
                    case maps:find(Key, State) of
                        {ok, #{ <<"status">> := <<"reserved">> } = Reservation} ->
                            {ok, Reservation, State};
                        {ok, Terminal} ->
                            {terminal, Terminal, State};
                        error ->
                            not_found
                    end;
                {error, Reason} ->
                    {error, Reason}
            end;
        {error, Reason} ->
            {error, Reason}
    end.

mark_reservation_charging(
    Account,
    Recipient,
    Quantity,
    Key,
    LedgerCharge,
    PayerBalance,
    RecipientBalance,
    State,
    NodeMsg
) ->
    Now = erlang:system_time(millisecond),
    Entry0 = maps:get(Key, State),
    Entry = Entry0#{
        <<"status">> => <<"charging">>,
        <<"quantity">> => Quantity,
        <<"recipient">> => Recipient,
        <<"payer-balance-before">> => PayerBalance,
        <<"recipient-balance-before">> => RecipientBalance,
        <<"ledger-charge">> => LedgerCharge,
        <<"charging-at">> => Now
    },
    case payout_intent(Account, Recipient, Quantity, Key, NodeMsg) of
        {ok, none} ->
            store_charging_reservation(Account, Key, Entry, State, NodeMsg);
        {ok, Intent} ->
            store_charging_reservation(
                Account, Key, Entry#{ <<"payout-intent">> => Intent },
                State, NodeMsg
            );
        Error -> Error
    end.

store_charging_reservation(Account, Key, Entry, State, NodeMsg) ->
    NewState = State#{ Key => Entry },
    case commit_intent(store_reservations(Account, NewState, NodeMsg), NodeMsg) of
        ok -> {ok, NewState};
        Error -> Error
    end.

%% @doc Bind a payout to the reserved charge before any ledger debit. The
%% trusted node configuration is checked here and again by withdraw/3 on retry.
payout_intent(Account, Recipient, Quantity, Key, NodeMsg) ->
    case auto_withdraw_enabled(#{}, NodeMsg) of
        false -> {ok, none};
        true ->
            case {Account =:= Recipient, reservation_amount(#{}, NodeMsg) > 0,
                    Key =/= undefined} of
                {true, _, _} -> {error, self_charge_cannot_fund_payout};
                {_, false, _} -> {error, payout_requires_positive_reservation};
                {_, _, false} -> {error, payout_requires_signed_request};
                _ -> validated_payout_intent(Account, Quantity, Key, NodeMsg)
            end
    end.

validated_payout_intent(Account, Quantity, Key, NodeMsg) ->
    WalletOpts = wallet_opts(NodeMsg),
    NodeAddress = normalize_target(maps:get(operator, WalletOpts)),
    Deposit = normalize_target(configured_value(
        <<"ao-payment-deposit-address">>, ao_payment_deposit_address,
        NodeAddress, NodeMsg
    )),
    Token = normalize_target(configured_value(
        <<"ao-payment-token">>, ao_payment_token, ?DEFAULT_AO_TOKEN, NodeMsg
    )),
    Beneficiary = payout_beneficiary(NodeMsg),
    Ledger = normalize_route(configured_ledger_path(NodeMsg)),
    Binding = {NodeAddress, Deposit, Ledger, Account, Key, Token, Beneficiary, Quantity},
    ID = hb_util:encode(crypto:hash(sha256, term_to_binary({p4_payout_v1, Binding}))),
    Request = hb_message:commit(#{
        <<"token">> => Token, <<"recipient">> => Beneficiary,
        <<"quantity">> => Quantity, <<"withdraw-id">> => ID
    }, WalletOpts),
    case {Deposit =:= NodeAddress, Beneficiary} of
        {false, _} -> {error, payout_deposit_must_be_node_wallet};
        {true, undefined} -> {error, payout_requires_beneficiary};
        {true, NodeAddress} -> {error, payout_beneficiary_is_node_wallet};
        {true, _} ->
            case validate_withdrawal(#{}, Request, NodeMsg) of
                {ok, Withdrawal} ->
                    {ok, Withdrawal#{
                        <<"node">> => NodeAddress, <<"deposit">> => Deposit,
                        <<"ledger">> => Ledger, <<"payer">> => Account,
                        <<"request-id">> => Key
                    }};
                Error -> Error
            end
    end.

%% @doc The automatic payout beneficiary: only an explicit
%% `ao-payment-withdraw-recipient'. The manual route's `p4-recipient' and
%% deposit-address fallbacks name the node's own accounts.
payout_beneficiary(NodeMsg) ->
    normalize_target(configured_value(
        <<"ao-payment-withdraw-recipient">>, ao_payment_withdraw_recipient,
        undefined, NodeMsg
    )).

%% @doc A reply to the push is not a debit: the ledger answers {ok, _} even
%% when its charge handler rejects the charge. A charge becomes `charged', with
%% or without payout, only when the ledger's state across the slot of its push
%% shows this charge's debit. A self charge moves no balance, so it keeps its
%% earlier handling. Uncertainty retains the charging reservation.
confirm_prepared_charge(Account, Key, Quantity, State, PushedSlot, NodeMsg) ->
    Entry = maps:get(Key, State),
    Recipient = maps:get(<<"recipient">>, Entry),
    case confirm_charge_debit(Account, Recipient, Quantity, Entry, PushedSlot, NodeMsg) of
        ok -> consume_reservation(Account, Key, Quantity, State, NodeMsg);
        Error -> Error
    end.

%% @doc The debit proof shared by held and unheld charges: `Entry' carries the
%% exact signed `ledger-charge' that was pushed.
confirm_charge_debit(Account, Account, _Quantity, _Entry, _PushedSlot, _NodeMsg) ->
    ok;
confirm_charge_debit(Account, Recipient, Quantity, Entry, PushedSlot, NodeMsg) ->
    Ledger = configured_ledger_path(NodeMsg),
    case charge_was_applied(
        Ledger, Account, Recipient, Quantity, Entry, PushedSlot, NodeMsg
    ) of
        {ok, _Slot} -> ok;
        {error, Reason} -> {error, {ledger_debit_not_confirmed, Reason}}
    end.

%% @doc The slot the ledger assigned to a pushed message, from its own reply.
pushed_slot(PushReply) ->
    try hb_util:int(hb_maps:get(<<"slot">>, PushReply, undefined, #{})) of
        Slot when Slot > 0 -> Slot;
        _ -> undefined
    catch
        _:_ -> undefined
    end.

%% @doc All charged paths converge here after durable charge completion, still
%% under the payer's account lock. An owed payout is handed back to charge/3,
%% which submits it once that lock is released.
finish_reserved_charge(#{ <<"payout-intent">> := _ }, Account, Key, Success, _NodeMsg) ->
    {payout_owed, Account, Key, Success};
finish_reserved_charge(_Entry, _Account, _Key, Success, _NodeMsg) ->
    Success.

%% @doc Submit the payout of a durable charge outside the account lock. Its
%% at-most-once guard is the payout's own withdrawal record and lock.
%% P4 remains successful even if payout is pending: an operator can repeat the
%% signed charge to inspect or resume payout without another debit or upload.
submit_owed_payout({payout_owed, Account, Key, Success}, NodeMsg) ->
    case load_reservations(Account, NodeMsg) of
        {ok, State} ->
            case maps:get(Key, State, undefined) of
                #{ <<"status">> := <<"charged">>, <<"payout-intent">> := Intent } ->
                    Result = try submit_reserved_payout(Intent, NodeMsg)
                        catch Class:Reason -> {error, format_reason({Class, Reason})}
                    end,
                    payout_charge_response(Success, Intent, Result);
                #{ <<"status">> := <<"charged">> } -> Success;
                _ -> payout_charge_response(Success, #{}, {error, charge_not_durable})
            end;
        Error -> payout_charge_response(Success, #{}, Error)
    end;
submit_owed_payout(Result, _NodeMsg) ->
    Result.

submit_reserved_payout(Intent, NodeMsg) ->
    WalletOpts = wallet_opts(NodeMsg),
    NodeAddress = normalize_target(maps:get(operator, WalletOpts)),
    Deposit = normalize_target(configured_value(
        <<"ao-payment-deposit-address">>, ao_payment_deposit_address,
        NodeAddress, NodeMsg
    )),
    Recipient = normalize_target(maps:get(<<"recipient">>, Intent)),
    case NodeAddress =:= maps:get(<<"node">>, Intent)
            andalso Deposit =:= maps:get(<<"deposit">>, Intent)
            andalso normalize_route(configured_ledger_path(NodeMsg)) =:=
                maps:get(<<"ledger">>, Intent)
            andalso Recipient =:= payout_beneficiary(NodeMsg)
            andalso Recipient =/= NodeAddress of
        false ->
            withdraw_error(409,
                <<"Payout identity, beneficiary or ledger configuration changed.">>);
        true ->
            Request = hb_message:commit(maps:with(
                [<<"token">>, <<"recipient">>, <<"quantity">>, <<"withdraw-id">>],
                Intent
            ), WalletOpts),
            withdraw(#{}, Request, NodeMsg)
    end.

payout_charge_response({ok, Charge}, Intent, Result) ->
    Receipt = case Result of
        {ok, Withdrawal} -> Withdrawal;
        {error, Reason} ->
            WithdrawID = maps:get(<<"withdraw-id">>, Intent, <<>>),
            %% Native p4 drops this body; report the pending payout.
            ?event(payment, {ao_payment_payout_pending,
                {withdraw_id, WithdrawID}, {reason, Reason}}),
            #{
                <<"status">> => <<"pending">>,
                <<"withdraw-id">> => WithdrawID,
                <<"reason">> => Reason
            }
    end,
    case is_map(Charge) of
        true -> {ok, Charge#{ <<"payout">> => Receipt }};
        false -> {ok, #{ <<"charge-result">> => Charge, <<"payout">> => Receipt }}
    end.

consume_reservation(Account, Key, Quantity, State, NodeMsg) ->
    Entry0 = maps:get(Key, State),
    Entry = Entry0#{
        <<"status">> => <<"charged">>,
        <<"quantity">> => Quantity,
        <<"charged-at">> => erlang:system_time(millisecond)
    },
    case store_reservations(Account, State#{ Key => Entry }, NodeMsg) of
        ok -> ok;
        Error ->
            Error
    end.

reserved_total(State) ->
    maps:fold(
        fun(_Key, Entry, Acc) ->
            case hb_maps:get(<<"status">>, Entry, undefined, #{}) of
                <<"reserved">> -> Acc + hb_maps:get(<<"amount">>, Entry, 0, #{});
                %% An in-flight charge may debit more than its hold.
                <<"charging">> ->
                    Acc + max(
                        hb_maps:get(<<"amount">>, Entry, 0, #{}),
                        hb_maps:get(<<"quantity">>, Entry, 0, #{})
                    );
                _ -> Acc
            end
        end,
        0,
        State
    ).

%% @doc Release holds that can no longer be charged: expired ones, and ones
%% whose admitting process has exited. p4 admits and charges a request in the
%% same request process, so a hold outlives that process only when p4 refused
%% the request or it ended without a charge.
prune_expired_reservations(State) ->
    Now = erlang:system_time(millisecond),
    NewState = maps:filter(
        fun(_Key, Entry) ->
            Status = hb_maps:get(<<"status">>, Entry, undefined, #{}),
            Expires = hb_maps:get(<<"expires-at">>, Entry, 0, #{}),
            Status =/= <<"reserved">> orelse
                (Expires > Now andalso hold_owner_alive(Entry))
        end,
        State
    ),
    {NewState, NewState =/= State}.

%% A hold without a readable owner is kept until it expires.
hold_owner_alive(#{ <<"owner">> := Owner }) when is_binary(Owner) ->
    try is_process_alive(list_to_pid(binary_to_list(Owner)))
    catch _:_ -> true
    end;
hold_owner_alive(_Entry) ->
    true.

maybe_store_pruned_reservations(Account, State, Changed, Result, NodeMsg) ->
    case persist_pruned_reservations(Account, State, Changed, NodeMsg) of
        ok -> Result;
        {error, Reason} ->
            payment_import_error(
                500,
                <<"Unable to persist AO payment reservation state.">>,
                Reason
            )
    end.

persist_pruned_reservations(_Account, _State, false, _NodeMsg) ->
    ok;
persist_pruned_reservations(Account, State, true, NodeMsg) ->
    store_reservations(Account, State, NodeMsg).

load_reservations(Account, NodeMsg) ->
    persistent_state_read(reservations_path(Account, NodeMsg), #{}, NodeMsg).

store_reservations(Account, State, NodeMsg) ->
    persistent_state_write(reservations_path(Account, NodeMsg), State, NodeMsg).

reservations_path(Account, NodeMsg) ->
    state_path(
        <<"reservations">>,
        {normalize_route(configured_ledger_path(NodeMsg)), Account}
    ).

reservation_amount(_Base, NodeMsg) ->
    int_config(
        <<"ao-payment-reservation-amount">>,
        ao_payment_reservation_amount,
        0,
        0,
        NodeMsg
    ).

reservation_ttl_ms(NodeMsg) ->
    positive_int_config(
        <<"ao-payment-reservation-ttl-ms">>,
        ao_payment_reservation_ttl_ms,
        ?DEFAULT_RESERVATION_TTL_MS,
        NodeMsg
    ).

%% @doc Verify that an AO message produced matching token debit/credit notices.
verify(_Base, Req, NodeMsg) ->
    MessageID =
        case request_value(<<"message-id">>, Req, undefined) of
            undefined -> request_value(<<"id">>, Req, undefined);
            ID -> ID
        end,
    Slot = request_value(<<"slot">>, Req, undefined),
    Sender = request_value(<<"sender">>, Req, undefined),
    Quantity0 = request_value(<<"quantity">>, Req, undefined),
    RequestedRecipient = request_value(<<"recipient">>, Req, undefined),
    case configured_payment_scope(Req, NodeMsg) of
        {error, ScopeError} ->
            {error, ScopeError};
        {ok, Token, Ledger, DepositAddress, LedgerPath} ->
            case {
                lists:any(fun missing_value/1, [MessageID, Slot, Sender, Quantity0]),
                parse_positive_quantity(Quantity0),
                normalize_target(Sender) =:= normalize_target(DepositAddress)
            } of
                {true, _, _} ->
                    {error, #{
                        <<"status">> => 400,
                        <<"body">> => <<"Missing message-id, slot, sender, or quantity.">>
                    }};
                {false, {error, _}, _} ->
                    {error, #{
                        <<"status">> => 400,
                        <<"body">> => <<"AO payment quantity must be positive.">>
                    }};
                {false, {ok, _Quantity}, true} ->
                    {error, #{
                        <<"status">> => 400,
                        <<"body">> => <<"AO payment sender cannot be the deposit address.">>
                    }};
                {false, {ok, Quantity}, false} ->
                    verify_payment(
                        Token,
                        Ledger,
                        DepositAddress,
                        LedgerPath,
                        MessageID,
                        Slot,
                        Sender,
                        hb_util:bin(Quantity),
                        RequestedRecipient,
                        NodeMsg
                    )
            end
    end.

verify_payment(
    Token,
    Ledger,
    DepositAddress,
    LedgerPath,
    MessageID,
    Slot,
    Sender,
    Quantity,
    RequestedRecipient,
    NodeMsg
) ->
    case fetch_schedule(Token, Slot, NodeMsg) of
        {ok, Result} ->
            Expected = #{
                <<"token">> => Token,
                <<"ledger">> => Ledger,
                <<"deposit-address">> => DepositAddress,
                <<"message-id">> => MessageID,
                <<"slot">> => hb_util:bin(Slot),
                <<"sender">> => Sender,
                <<"quantity">> => Quantity,
                <<"ledger-path">> => LedgerPath,
                <<"requested-recipient">> => RequestedRecipient
            },
            case verify_schedule(Result, Expected, NodeMsg) of
                ok ->
                    case fetch_result(Token, Slot, NodeMsg) of
                        {ok, ComputeResult} ->
                            verify_result(ComputeResult, Expected, NodeMsg);
                        {error, Reason} ->
                            fetch_error(Reason)
                    end;
                Error ->
                    Error
            end;
        {error, Reason} ->
            fetch_error(Reason)
    end.

configured_payment_scope(Req, NodeMsg) ->
    Token = configured_value(
        <<"ao-payment-token">>,
        ao_payment_token,
        ?DEFAULT_AO_TOKEN,
        NodeMsg
    ),
    DepositAddress =
        case configured_value(
            <<"ao-payment-deposit-address">>,
            ao_payment_deposit_address,
            undefined,
            NodeMsg
        ) of
            undefined -> configured_value(<<"operator">>, operator, undefined, NodeMsg);
            Address -> Address
        end,
    LedgerPath = configured_ledger_path(NodeMsg),
    case configured_payment_ledger(LedgerPath, NodeMsg) of
        {error, LedgerReason} ->
            {error, #{
                <<"status">> => 500,
                <<"body">> => <<"AO payment ledger identity is not available.">>,
                <<"reason">> => format_reason(LedgerReason)
            }};
        {ok, Ledger} ->
            configured_payment_scope(
                Req,
                Token,
                Ledger,
                DepositAddress,
                LedgerPath
            )
    end.

configured_payment_scope(Req, Token, Ledger, DepositAddress, LedgerPath) ->
    case lists:any(fun missing_value/1, [Token, Ledger, DepositAddress, LedgerPath]) of
        true ->
            {error, #{
                <<"status">> => 500,
                <<"body">> => <<"AO payment scope is not fully configured.">>
            }};
        false ->
            Scope = [
                {<<"token">>, Token},
                {<<"ledger">>, Ledger},
                {<<"deposit-address">>, DepositAddress},
                {<<"ledger-path">>, LedgerPath}
            ],
            case lists:dropwhile(
                fun({Key, Expected}) -> request_scope_matches(Key, Expected, Req) end,
                Scope
            ) of
                [] ->
                    {ok,
                        normalize_target(Token),
                        normalize_target(Ledger),
                        normalize_target(DepositAddress),
                        normalize_route(LedgerPath)};
                [{Key, _Expected} | _] ->
                    {error, #{
                        <<"status">> => 400,
                        <<"body">> => <<"AO payment request conflicts with configured scope.">>,
                        <<"field">> => Key
                    }}
            end
    end.

configured_payment_ledger(LedgerPath, NodeMsg) ->
    case configured_value(
        <<"ao-payment-ledger">>,
        ao_payment_ledger,
        undefined,
        NodeMsg
    ) of
        undefined -> derive_ledger_id(LedgerPath, NodeMsg);
        Ledger -> matching_ledger(normalize_target(Ledger), LedgerPath, NodeMsg)
    end.

%% @doc An explicit `ao-payment-ledger' must name the process behind
%% `ao-payment-ledger-path': Credit-Notices are scheduled onto their target,
%% while balances and settlement are read through the path.
matching_ledger(Ledger, undefined, _NodeMsg) ->
    {ok, Ledger};
matching_ledger(Ledger, LedgerPath, NodeMsg) ->
    Route = normalize_route(LedgerPath),
    case Route =:= <<"/", Ledger/binary, "~process@1.0">> orelse
        derive_ledger_id(LedgerPath, NodeMsg) =:= {ok, Ledger}
    of
        true -> {ok, Ledger};
        false ->
            {error,
                <<"ao-payment-ledger ", Ledger/binary,
                    " is not the process at ao-payment-ledger-path ",
                    Route/binary>>}
    end.

derive_ledger_id(undefined, _NodeMsg) ->
    {error, missing_ledger_path};
derive_ledger_id(LedgerPath, NodeMsg) ->
    try
        LedgerName = ledger_process_name(normalize_route(LedgerPath)),
        Opts = ledger_resolve_opts(NodeMsg),
        case hb_ao:resolve(
            #{ <<"device">> => <<"node-process@1.0">> },
            LedgerName,
            Opts
        ) of
            {ok, LedgerMsg} ->
                {ok, hb_util:human_id(hb_message:id(LedgerMsg, signed, Opts))};
            {error, Reason} ->
                {error, Reason}
        end
    catch
        Class:CatchReason -> {error, {Class, CatchReason}}
    end.

%% @doc The node process name in a ledger route, in the README form
%% `/~node-process@1.0/<name>' or the `/<name>~node-process@1.0' form.
ledger_process_name(<<"/~node-process@1.0/", LedgerName/binary>>) ->
    LedgerName;
ledger_process_name(<<"/", NamedPath/binary>>) ->
    [LedgerName, _Device] = binary:split(NamedPath, <<"~">>),
    LedgerName.

request_scope_matches(Key, Expected, Req) ->
    case direct_get(Key, Req) of
        undefined -> true;
        Supplied when Key =:= <<"ledger-path">> ->
            normalize_route(Supplied) =:= normalize_route(Expected);
        Supplied ->
            normalize_target(Supplied) =:= normalize_target(Expected)
    end.

missing_value(undefined) -> true;
missing_value(<<"undefined">>) -> true;
missing_value(<<>>) -> true;
missing_value(_) -> false.

fetch_schedule(Token, Slot, NodeMsg) ->
    BaseURL = mainnet_url(NodeMsg),
    SlotBin = hb_util:bin(Slot),
    URL =
        <<BaseURL/binary, "/", Token/binary, "~process@1.0/schedule?from=",
            SlotBin/binary, "&to=", SlotBin/binary, "&accept=application/aos-2">>,
    fetch_json(URL).

fetch_result(Token, Slot, NodeMsg) ->
    BaseURL = mainnet_url(NodeMsg),
    SlotBin = hb_util:bin(Slot),
    URL =
        <<BaseURL/binary, "/", Token/binary, "~process@1.0/compute&slot=",
            SlotBin/binary,
            "/results?require-codec=application/json&accept-bundle=true">>,
    fetch_json(URL).

mainnet_url(NodeMsg) ->
    URL0 = hb_opts:get(ao_payment_mainnet_url, ?DEFAULT_MAINNET_URL, NodeMsg),
    case binary:last(URL0) of
            $/ -> binary:part(URL0, 0, byte_size(URL0) - 1);
            _ -> URL0
    end.

fetch_json(URL) ->
    case httpc:request(
        get,
        {binary_to_list(URL), [{"accept", "application/json"}]},
        http_options(),
        [{body_format, binary}]
    ) of
        {ok, {{_, 200, _}, _Headers, Body}} ->
            {ok, hb_json:decode(Body)};
        {ok, {{_, Status, _}, _Headers, Body}} ->
            {error, {http_status, Status, Body}};
        {error, Reason} ->
            {error, Reason}
    end.

fetch_error(Reason) ->
    {error, #{
        <<"status">> => 502,
        <<"body">> => <<"Unable to fetch AO payment data from mainnet endpoint.">>,
        <<"reason">> => format_reason(Reason)
    }}.

format_reason(Reason) when is_binary(Reason) -> Reason;
format_reason(Reason) ->
    iolist_to_binary(io_lib:format("~p", [Reason])).

verify_schedule(Schedule, Expected, NodeMsg) ->
    Edges = hb_maps:get(<<"edges">>, Schedule, [], NodeMsg),
    MessageID = hb_maps:get(<<"message-id">>, Expected, undefined, NodeMsg),
    DepositAddress = hb_maps:get(<<"deposit-address">>, Expected, undefined, NodeMsg),
    Quantity = hb_maps:get(<<"quantity">>, Expected, undefined, NodeMsg),
    Slot = hb_maps:get(<<"slot">>, Expected, undefined, NodeMsg),
    Found =
        lists:any(
            fun(Edge) ->
                Node = hb_maps:get(<<"node">>, Edge, #{}, NodeMsg),
                Message = hb_maps:get(<<"message">>, Node, #{}, NodeMsg),
                Assignment = hb_maps:get(<<"assignment">>, Node, #{}, NodeMsg),
                MessageTags = hb_maps:get(<<"Tags">>, Message, [], NodeMsg),
                AssignmentTags = hb_maps:get(<<"Tags">>, Assignment, [], NodeMsg),
                hb_maps:get(<<"Id">>, Message, undefined, NodeMsg) =:= MessageID
                    andalso tag_value(MessageTags, <<"Action">>, NodeMsg) =:= <<"Transfer">>
                    andalso tag_value(MessageTags, <<"Recipient">>, NodeMsg) =:= DepositAddress
                    andalso hb_util:bin(tag_value(MessageTags, <<"Quantity">>, NodeMsg)) =:= Quantity
                    andalso hb_util:bin(tag_value(AssignmentTags, <<"Nonce">>, NodeMsg)) =:= Slot
            end,
            Edges
        ),
    case Found of
        true -> ok;
        false ->
            {error, #{
                <<"status">> => 402,
                <<"body">> => <<"AO schedule did not contain the expected Transfer assignment.">>
            }}
    end.

verify_result(Result, Expected, NodeMsg) ->
    Raw = hb_maps:get(<<"raw">>, Result, Result, NodeMsg),
    Messages = hb_maps:get(<<"Messages">>, Raw, [], NodeMsg),
    DepositAddress = hb_maps:get(<<"deposit-address">>, Expected, undefined, NodeMsg),
    Sender = hb_maps:get(<<"sender">>, Expected, undefined, NodeMsg),
    Quantity = hb_maps:get(<<"quantity">>, Expected, undefined, NodeMsg),
    Debit = find_notice(
        <<"Debit-Notice">>,
        Sender,
        #{<<"Recipient">> => DepositAddress, <<"Quantity">> => Quantity},
        Messages,
        NodeMsg
    ),
    Credit = find_notice(
        <<"Credit-Notice">>,
        DepositAddress,
        #{<<"Sender">> => Sender, <<"Quantity">> => Quantity},
        Messages,
        NodeMsg
    ),
    case {Debit, Credit} of
        {{value, _DebitMsg}, {value, CreditMsg}} ->
            credit_to_payment(CreditMsg, Expected, NodeMsg);
        _ ->
            {error, #{
                <<"status">> => 402,
                <<"body">> => <<"AO result did not contain the expected Debit-Notice and Credit-Notice.">>
            }}
    end.

find_notice(Action, Target, RequiredTags, Messages, NodeMsg) ->
    lists:search(
        fun(Msg) ->
            Tags = hb_maps:get(<<"Tags">>, Msg, [], NodeMsg),
            hb_maps:get(<<"Target">>, Msg, undefined, NodeMsg) =:= Target
                andalso tag_value(Tags, <<"Action">>, NodeMsg) =:= Action
                andalso maps:fold(
                    fun(Name, Value, Acc) ->
                        Acc andalso hb_util:bin(tag_value(Tags, Name, NodeMsg)) =:= Value
                    end,
                    true,
                    RequiredTags
                )
        end,
        Messages
    ).

credit_to_payment(CreditMsg, Expected, NodeMsg) ->
    Tags = hb_maps:get(<<"Tags">>, CreditMsg, [], NodeMsg),
    Sender = hb_maps:get(<<"sender">>, Expected, undefined, NodeMsg),
    RequestedRecipient = hb_maps:get(<<"requested-recipient">>, Expected, undefined, NodeMsg),
    Recipient =
        case tag_value(Tags, <<"X-HB-Recipient">>, NodeMsg) of
            undefined -> Sender;
            ForwardedRecipient ->
                %% Credit the normalised address that P4 reads for this
                %% account, and refuse anything that is not an address.
                case hb_committer:address(ForwardedRecipient) of
                    {ok, Account} -> Account;
                    error -> invalid
                end
        end,
    case RequestedRecipient =:= undefined orelse
            normalize_target(RequestedRecipient) =:= Recipient of
        _ when Recipient =:= invalid ->
            {error, #{
                <<"status">> => 400,
                <<"body">> =>
                    <<"AO Credit-Notice X-HB-Recipient is not an Arweave address.">>,
                <<"tag">> => <<"X-HB-Recipient">>,
                <<"recipient">> => tag_value(Tags, <<"X-HB-Recipient">>, NodeMsg)
            }};
        true ->
            {ok, #{
                <<"token">> => hb_maps:get(<<"token">>, Expected, undefined, NodeMsg),
                <<"message-id">> => hb_maps:get(<<"message-id">>, Expected, undefined, NodeMsg),
                <<"ledger">> => hb_maps:get(<<"ledger">>, Expected, undefined, NodeMsg),
                <<"ledger-path">> => hb_maps:get(<<"ledger-path">>, Expected, undefined, NodeMsg),
                <<"sender">> => Sender,
                <<"recipient">> => Recipient,
                <<"quantity">> => hb_maps:get(<<"quantity">>, Expected, undefined, NodeMsg),
                <<"notice-reference">> => tag_value(Tags, <<"Reference">>, NodeMsg)
            }};
        false ->
            {error, #{
                <<"status">> => 400,
                <<"body">> => <<"Requested recipient does not match AO Credit-Notice.">>,
                <<"recipient">> => Recipient
            }}
    end.

prepare_payment_import(Payment, NodeMsg) ->
    case read_ledger_balance(Payment, NodeMsg) of
        {ok, BeforeBalance} ->
            Quantity =
                hb_util:int(
                    hb_maps:get(<<"quantity">>, Payment, undefined, NodeMsg)
                ),
            {ok, Payment#{
                <<"status">> => <<"prepared">>,
                <<"balance-before">> => BeforeBalance,
                <<"expected-balance">> => BeforeBalance + Quantity,
                <<"credit-notice">> => prepare_credit_notice(Payment, NodeMsg)
            }};
        Error ->
            Error
    end.

schedule_new_import(PaymentKey, PendingPayment, NodeMsg) ->
    case schedule_credit_notice(PendingPayment, NodeMsg) of
        {ok, _ScheduleResult} ->
            ScheduledPayment = PendingPayment#{ <<"status">> => <<"scheduled">> },
            case store_import(PaymentKey, ScheduledPayment, NodeMsg) of
                ok -> settle_import(PaymentKey, ScheduledPayment, NodeMsg);
                {error, Reason} ->
                    payment_import_error(
                        500,
                        <<"AO payment was scheduled but its durable state could not be updated.">>,
                        Reason
                    )
            end;
        {error, Reason} ->
            payment_import_error(
                502,
                <<"Unable to schedule AO payment credit into local ledger.">>,
                Reason
            )
    end.

settle_import(PaymentKey, PendingPayment, NodeMsg) ->
    case await_imported_payment(PendingPayment, NodeMsg) of
        {ok, ImportedPayment0} ->
            ImportedPayment = maps:remove(
                <<"credit-notice">>,
                ImportedPayment0#{ <<"status">> => <<"imported">> }
            ),
            case store_import(PaymentKey, ImportedPayment, NodeMsg) of
                ok -> {ok, ImportedPayment};
                {error, Reason} ->
                    payment_import_error(
                        500,
                        <<"AO payment settled but its durable import record could not be updated.">>,
                        Reason
                    )
            end;
        Error ->
            Error
    end.

load_import(PaymentKey, NodeMsg) ->
    case persistent_state_read(import_path(PaymentKey), undefined, NodeMsg) of
        {ok, undefined} ->
            load_legacy_import(PaymentKey, NodeMsg);
        {ok, Payment} when is_map(Payment) ->
            {ok, Payment};
        {ok, _Invalid} ->
            {error, invalid_import_state};
        Error ->
            Error
    end.

load_legacy_import(PaymentKey, NodeMsg) ->
    Imports = hb_opts:get(ao_payment_imports, #{}, NodeMsg),
    case maps:find(PaymentKey, Imports) of
        {ok, Payment} when is_map(Payment) ->
            case store_import(PaymentKey, Payment, NodeMsg) of
                ok -> {ok, Payment};
                Error -> Error
            end;
        _ ->
            not_found
    end.

store_import(PaymentKey, Payment, NodeMsg) ->
    persistent_state_write(import_path(PaymentKey), Payment, NodeMsg).

import_path(PaymentKey) ->
    state_path(<<"imports">>, PaymentKey).

with_payment_lock(PaymentKey, Fun) ->
    Lock = {{?MODULE, node(), import, PaymentKey}, self()},
    case global:trans(Lock, Fun) of
        aborted ->
            payment_import_error(
                503,
                <<"Unable to acquire AO payment import lock.">>,
                import_lock_aborted
            );
        Result ->
            Result
    end.

submit_and_store_withdrawal(Key, Withdrawal, NodeMsg) ->
    submit_and_store_withdrawal(
        Key,
        Withdrawal,
        NodeMsg,
        fun submit_prepared_withdrawal/2
    ).

submit_and_store_withdrawal(Key, Withdrawal, NodeMsg, SubmitFun) ->
    case load_withdrawal(Key, NodeMsg) of
        {ok, Existing} ->
            existing_withdrawal_response(Key, Existing, Withdrawal, NodeMsg, SubmitFun);
        not_found ->
            store_and_submit_withdrawal(
                Key,
                prepare_withdrawal(Withdrawal, NodeMsg),
                NodeMsg,
                SubmitFun
            );
        {error, Reason} ->
            payment_import_error(
                500,
                <<"Unable to read AO withdrawal state.">>,
                Reason
            )
    end.

%% @doc Persist the signed item as prepared, then make the one submission.
%% A crash in between leaves it prepared, which is never resubmitted.
store_and_submit_withdrawal(Key, Prepared, NodeMsg, SubmitFun) ->
    case commit_intent(store_withdrawal(Key, Prepared, NodeMsg), NodeMsg) of
        ok ->
            complete_withdrawal_submission(
                Key,
                Prepared,
                NodeMsg,
                SubmitFun
            );
        {error, Reason} ->
            payment_import_error(
                500,
                <<"Unable to persist AO withdrawal intent before submission.">>,
                Reason
            )
    end.

complete_withdrawal_submission(Key, Prepared, NodeMsg, SubmitFun) ->
    case SubmitFun(Prepared, NodeMsg) of
        {ok, SubmitResult} ->
            Submitted = Prepared#{
                <<"status">> => <<"submitted">>,
                <<"submitted-at">> => erlang:system_time(millisecond),
                <<"submit-response">> => SubmitResult
            },
            case store_withdrawal(Key, Submitted, NodeMsg) of
                ok ->
                    {ok, withdrawal_response(Submitted)};
                {error, Reason} ->
                    payment_import_error(
                        503,
                        <<"AO withdrawal was submitted but its durable state could not be updated; automatic resubmission is disabled.">>,
                        Reason
                    )
            end;
        {error, Reason} ->
            %% Only a connection that never opened proves the item never left
            %% the node. Any other failure may follow delivery.
            Failed = Prepared#{
                <<"status">> => case submission_never_sent(Reason) of
                    true -> <<"unsent">>;
                    false -> <<"uncertain">>
                end,
                <<"submit-error">> => format_reason(Reason)
            },
            _ = store_withdrawal(Key, Failed, NodeMsg),
            uncertain_withdrawal_error(Failed, Reason)
    end.

%% @doc httpc returns failed_connect only when the connection opened for the
%% request never completed (refused, unresolvable, connect timeout or TLS
%% handshake), before any request byte was written. post_legacy_mu makes that
%% connection its only attempt, so the signed item provably never left.
submission_never_sent({failed_connect, _}) -> true;
submission_never_sent(_) -> false.

existing_withdrawal_response(Key, Existing, Withdrawal, NodeMsg, SubmitFun) ->
    case withdrawal_matches(Existing, Withdrawal, NodeMsg) of
        false ->
            withdraw_error(
                409,
                <<"AO withdrawal ID conflicts with an existing withdrawal intent.">>
            );
        true ->
            case payment_status(Existing) of
                <<"submitted">> ->
                    {ok,
                        (withdrawal_response(Existing))#{
                            <<"status">> => <<"already-submitted">>
                        }};
                <<"already-submitted">> ->
                    {ok, withdrawal_response(Existing)};
                <<"unsent">> ->
                    %% The same signed item, to the MU configured now, through
                    %% the same prepared-then-submit guard as a first attempt.
                    store_and_submit_withdrawal(
                        Key,
                        (maps:remove(<<"submit-error">>, Existing))#{
                            <<"status">> => <<"prepared">>,
                            <<"submit-url">> =>
                                hb_maps:get(<<"submit-url">>, Withdrawal, ?DEFAULT_SUBMIT_URL, NodeMsg)
                        },
                        NodeMsg,
                        SubmitFun
                    );
                _ ->
                    {error, #{
                        <<"status">> => 503,
                        <<"body">> =>
                            <<"AO withdrawal outcome is uncertain; automatic resubmission is disabled.">>,
                        <<"message-id">> =>
                            hb_maps:get(<<"message-id">>, Existing, undefined, NodeMsg)
                    }}
            end
    end.

withdrawal_matches(Existing, Withdrawal, NodeMsg) ->
    try
        normalize_target(hb_maps:get(<<"token">>, Existing, undefined, NodeMsg)) =:=
            normalize_target(hb_maps:get(<<"token">>, Withdrawal, undefined, NodeMsg))
            andalso normalize_target(
                hb_maps:get(<<"recipient">>, Existing, undefined, NodeMsg)
            ) =:= normalize_target(
                hb_maps:get(<<"recipient">>, Withdrawal, undefined, NodeMsg)
            )
            andalso hb_util:int(
                hb_maps:get(<<"quantity">>, Existing, undefined, NodeMsg)
            ) =:= hb_util:int(
                hb_maps:get(<<"quantity">>, Withdrawal, undefined, NodeMsg)
            )
    catch
        _:_ -> false
    end.

withdrawal_response(Withdrawal) ->
    maps:without([<<"signed-item">>], Withdrawal).

load_withdrawal(Key, NodeMsg) ->
    case persistent_state_read(withdrawal_path(Key), undefined, NodeMsg) of
        {ok, undefined} ->
            load_legacy_withdrawal(Key, NodeMsg);
        {ok, Withdrawal} when is_map(Withdrawal) ->
            {ok, Withdrawal};
        {ok, _Invalid} ->
            {error, invalid_withdrawal_state};
        Error ->
            Error
    end.

load_legacy_withdrawal(Key, NodeMsg) ->
    Withdrawals = hb_opts:get(ao_payment_withdrawals, #{}, NodeMsg),
    case maps:find(Key, Withdrawals) of
        {ok, Withdrawal} when is_map(Withdrawal) ->
            case store_withdrawal(Key, Withdrawal, NodeMsg) of
                ok -> {ok, Withdrawal};
                Error -> Error
            end;
        _ ->
            not_found
    end.

store_withdrawal(Key, Withdrawal, NodeMsg) ->
    persistent_state_write(withdrawal_path(Key), Withdrawal, NodeMsg).

withdrawal_path(Key) ->
    state_path(<<"withdrawals">>, Key).

with_withdrawal_lock(Key, Fun) ->
    Lock = {{?MODULE, node(), withdrawal, Key}, self()},
    case global:trans(Lock, Fun) of
        aborted ->
            payment_import_error(
                503,
                <<"Unable to acquire AO withdrawal lock.">>,
                withdrawal_lock_aborted
            );
        Result ->
            Result
    end.

auto_withdraw_enabled(_Base, NodeMsg) ->
    Value = configured_value(
        <<"ao-payment-auto-withdraw">>,
        ao_payment_auto_withdraw,
        false,
        NodeMsg
    ),
    case enabled(Value) of
        invalid -> invalid_setting(<<"ao-payment-auto-withdraw">>, Value);
        Enabled -> Enabled
    end.

prepare_credit_notice(Payment, NodeMsg) ->
    Opts = wallet_opts(NodeMsg),
    Ledger = hb_maps:get(<<"ledger">>, Payment, undefined, NodeMsg),
    hb_message:commit(
        #{
            <<"target">> => Ledger,
            <<"type">> => <<"Message">>,
            <<"action">> => <<"Credit-Notice">>,
            <<"from-process">> => hb_maps:get(<<"token">>, Payment, undefined, NodeMsg),
            <<"recipient">> => hb_maps:get(<<"recipient">>, Payment, undefined, NodeMsg),
            <<"quantity">> => hb_util:int(hb_maps:get(<<"quantity">>, Payment, undefined, NodeMsg)),
            <<"sender">> => hb_maps:get(<<"sender">>, Payment, undefined, NodeMsg),
            <<"ao-payment-id">> => hb_maps:get(<<"message-id">>, Payment, undefined, NodeMsg)
        },
        Opts
    ).

schedule_credit_notice(Payment, NodeMsg) ->
    Opts = wallet_opts(NodeMsg),
    LedgerRoute = ledger_route(Payment, NodeMsg),
    CreditNotice = hb_maps:get(<<"credit-notice">>, Payment, undefined, NodeMsg),
    case CreditNotice of
        undefined ->
            {error, missing_persisted_credit_notice};
        _ ->
            schedule_credit_notice_at(LedgerRoute, CreditNotice, Opts, NodeMsg)
    end.

schedule_credit_notice_at(LedgerRoute, CreditNotice, Opts, NodeMsg) ->
    Node = local_node(NodeMsg),
    try
        hb_http:post(
            Node,
            <<LedgerRoute/binary, "/schedule">>,
            CreditNotice,
            Opts
        )
    catch
        Class:Reason ->
            {error, {Class, Reason}}
    end.

await_imported_payment(Payment, NodeMsg) ->
    BeforeBalance =
        hb_maps:get(<<"balance-before">>, Payment, 0, NodeMsg),
    ExpectedBalance =
        hb_maps:get(
            <<"expected-balance">>,
            Payment,
            BeforeBalance +
                hb_util:int(hb_maps:get(<<"quantity">>, Payment, undefined, NodeMsg)),
            NodeMsg
        ),
    Deadline =
        erlang:monotonic_time(millisecond) + settlement_timeout_ms(NodeMsg),
    wait_for_ledger_credit(
        Payment,
        BeforeBalance,
        ExpectedBalance,
        Deadline,
        undefined,
        NodeMsg
    ).

wait_for_ledger_credit(Payment, BeforeBalance, ExpectedBalance, Deadline, _LastSeen, NodeMsg) ->
    case read_ledger_balance(Payment, NodeMsg) of
        {ok, Balance} when Balance >= ExpectedBalance ->
            {ok, Payment#{
                <<"status">> => <<"imported">>,
                <<"balance-before">> => BeforeBalance,
                <<"balance-after">> => Balance,
                <<"expected-balance">> => ExpectedBalance
            }};
        {ok, Balance} ->
            wait_or_timeout(
                Payment,
                BeforeBalance,
                ExpectedBalance,
                Deadline,
                {balance, Balance},
                NodeMsg
            );
        {error, #{ <<"body">> := <<"Local payment ledger computation failed.">> }} =
                Failure ->
            Failure;
        {error, Error} ->
            wait_or_timeout(
                Payment,
                BeforeBalance,
                ExpectedBalance,
                Deadline,
                {error, Error},
                NodeMsg
            )
    end.

wait_or_timeout(Payment, BeforeBalance, ExpectedBalance, Deadline, LastSeen, NodeMsg) ->
    Now = erlang:monotonic_time(millisecond),
    case Now >= Deadline of
        true ->
            settlement_timeout_error(
                Payment,
                BeforeBalance,
                ExpectedBalance,
                LastSeen,
                NodeMsg
            );
        false ->
            timer:sleep(erlang:min(settlement_poll_ms(NodeMsg), Deadline - Now)),
            wait_for_ledger_credit(
                Payment,
                BeforeBalance,
                ExpectedBalance,
                Deadline,
                LastSeen,
                NodeMsg
            )
    end.

read_ledger_balance(Payment, NodeMsg) ->
    LedgerRoute = ledger_route(Payment, NodeMsg),
    Recipient = hb_maps:get(<<"recipient">>, Payment, undefined, NodeMsg),
    case Recipient of
        undefined ->
            payment_import_error(
                400,
                <<"AO payment did not resolve a local ledger recipient.">>,
                missing_recipient
            );
        _ ->
            read_ledger_balance_at(LedgerRoute, Recipient, NodeMsg)
    end.

%% @doc Read from the configured ledger. `not_found' from a ledger that
%% resolves is an account (or balance) it does not hold, read as 0 by the
%% callers. A ledger path that does not resolve is never read as a balance.
resolve_ledger_read(LedgerRoute, Path, ResolveOpts) ->
    case hb_ao:resolve(#{ <<"path">> => Path }, ResolveOpts) of
        {error, not_found} = NotFound ->
            case hb_ao:resolve(
                #{ <<"path">> => <<LedgerRoute/binary, "/now">> },
                ResolveOpts
            ) of
                {ok, _} -> NotFound;
                {error, not_found} -> {unresolved_ledger, LedgerRoute};
                Other -> Other
            end;
        Result ->
            Result
    end.

unresolved_ledger_error(LedgerRoute) ->
    {error, #{
        <<"status">> => 500,
        <<"body">> => <<"The configured AO payment ledger path does not resolve.">>,
        <<"setting">> => <<"ao-payment-ledger-path">>,
        <<"ledger-path">> => LedgerRoute
    }}.

read_ledger_balance_at(LedgerPath, Recipient, ResolveOpts) ->
    LedgerRoute = normalize_route(LedgerPath),
    BalancePath = <<LedgerRoute/binary, "/now/balance/", Recipient/binary>>,
    case resolve_ledger_read(LedgerRoute, BalancePath, ResolveOpts) of
        {ok, Balance} ->
            normalize_balance(Balance);
        {unresolved_ledger, Route} ->
            unresolved_ledger_error(Route);
        {error, Reason} when Reason =:= not_found ->
            {ok, 0};
        {error, Reason} ->
            payment_import_error(
                503,
                <<"Unable to read local payment ledger balance.">>,
                Reason
            );
        {failure, Reason} ->
            ledger_failure_error(Reason)
    end.

read_p4_ledger_balance_at(LedgerPath, Recipient, ResolveOpts) ->
    read_p4_ledger_balance_at(
        LedgerPath,
        Recipient,
        ResolveOpts,
        ?LEDGER_READ_ATTEMPTS
    ).

read_p4_ledger_balance_at(LedgerPath, Recipient, ResolveOpts, Attempts) ->
    LedgerRoute = normalize_route(LedgerPath),
    BalancePath = <<LedgerRoute/binary, "/now/balance">>,
    case resolve_ledger_read(LedgerRoute, BalancePath, ResolveOpts) of
        {ok, Balances} when is_map(Balances) ->
            normalize_balance(hb_ao:get(Recipient, Balances, 0, ResolveOpts));
        {ok, Balance} ->
            normalize_balance(Balance);
        {unresolved_ledger, Route} ->
            unresolved_ledger_error(Route);
        {error, Reason} when Reason =:= not_found ->
            {ok, 0};
        {failure, Reason} ->
            ledger_failure_error(Reason);
        {error, _Reason} when Attempts > 1 ->
            timer:sleep(?LEDGER_READ_RETRY_MS),
            read_p4_ledger_balance_at(
                LedgerPath,
                Recipient,
                ResolveOpts,
                Attempts - 1
            );
        {error, Reason} ->
            payment_import_error(
                503,
                <<"Unable to read local payment ledger balance.">>,
                Reason
            )
    end.

%% @doc A ledger computation failure (for example a Lua error) is not
%% transient, so it is reported at once and never read as a balance.
ledger_failure_error(Reason) ->
    payment_import_error(
        503,
        <<"Local payment ledger computation failed.">>,
        Reason
    ).

ledger_resolve_opts(NodeMsg) ->
    lists:foldl(
        fun({OptKey, MsgKey}, Acc) ->
            case hb_opts:get(OptKey, undefined) of
                undefined -> Acc;
                Value -> Acc#{ OptKey => Value, MsgKey => Value }
            end
        end,
        NodeMsg,
        [
            {preloaded_store, <<"preloaded-store">>},
            {preloaded_devices_index, <<"preloaded-devices-index">>}
        ]
    ).

balance_target(Req, NodeMsg) ->
    case normalize_target(direct_get(<<"target">>, Req)) of
        undefined ->
            case direct_get(<<"request">>, Req) of
                undefined -> signer_target(Req, NodeMsg);
                NestedReq ->
                    case target_from_message(NestedReq, NodeMsg) of
                        undefined -> signer_target(Req, NodeMsg);
                        Target -> Target
                    end
            end;
        Target ->
            Target
    end.

target_from_message(Msg, NodeMsg) ->
    case normalize_target(direct_get(<<"target">>, Msg)) of
        undefined -> signer_target(Msg, NodeMsg);
        Target ->
            Target
    end.

signer_target(Msg, NodeMsg) ->
    case message_signers(Msg, NodeMsg) of
        [] -> undefined;
        [Signer | _] -> normalize_target(Signer)
    end.

message_signers(Msg, _NodeMsg) when is_map(Msg), map_size(Msg) =:= 0 ->
    [];
message_signers(Msg, NodeMsg) ->
    try hb_message:signers(Msg, NodeMsg)
    catch
        _:_ -> []
    end.

normalize_target(Target) when is_binary(Target) ->
    try hb_util:human_id(hb_util:committer_address(Target))
    catch _:_ -> Target
    end;
normalize_target(_) ->
    undefined.

enabled(true) -> true;
enabled(<<"true">>) -> true;
enabled(1) -> true;
enabled(<<"1">>) -> true;
enabled(false) -> false;
enabled(<<"false">>) -> false;
enabled(0) -> false;
enabled(<<"0">>) -> false;
enabled(_) -> invalid.

normalize_balance(Balance) ->
    try {ok, hb_util:int(Balance)}
    catch
        _:_ ->
            payment_import_error(
                503,
                <<"Local payment ledger returned a non-integer balance.">>,
                Balance
            )
    end.

payment_import_error(Status, Body, Reason) ->
    {error, #{
        <<"status">> => Status,
        <<"body">> => Body,
        <<"reason">> => format_reason(Reason)
    }}.

settlement_timeout_error(Payment, BeforeBalance, ExpectedBalance, LastSeen, NodeMsg) ->
    Timeout = settlement_timeout_ms(NodeMsg),
    Error = #{
        <<"status">> => 503,
        <<"body">> =>
            <<"AO payment import did not settle before timeout; automatic scheduling retry is disabled.">>,
        <<"balance-before">> => BeforeBalance,
        <<"expected-balance">> => ExpectedBalance,
        <<"timeout-ms">> => Timeout,
        <<"recipient">> => hb_maps:get(<<"recipient">>, Payment, undefined, NodeMsg),
        <<"message-id">> => hb_maps:get(<<"message-id">>, Payment, undefined, NodeMsg)
    },
    {error, annotate_last_seen(Error, LastSeen)}.

annotate_last_seen(Error, undefined) ->
    Error;
annotate_last_seen(Error, {balance, Balance}) ->
    Error#{ <<"last-balance">> => Balance };
annotate_last_seen(Error, {error, {error, LastError}}) ->
    Error#{
        <<"last-error">> =>
            hb_maps:get(<<"body">>, LastError, format_reason(LastError), #{})
    };
annotate_last_seen(Error, {error, LastError}) ->
    Error#{ <<"last-error">> => format_reason(LastError) }.

validate_withdrawal(Base, Req, NodeMsg) ->
    case authorize_withdrawal(Base, Req, NodeMsg) of
        {ok, Authorized} -> validate_withdrawal_fields(Base, Authorized, NodeMsg);
        Error -> Error
    end.

authorize_withdrawal(Base, Req, NodeMsg) ->
    ExpectedSecret = withdraw_secret(NodeMsg),
    SuppliedSecret = direct_get(<<"withdraw-secret">>, Req),
    case ExpectedSecret of
        SuppliedSecret when ExpectedSecret =/= undefined ->
            {ok, Req};
        _ ->
            authorize_withdrawal_signer(Base, Req, NodeMsg)
    end.

%% A signed withdrawal is the part of the request that every commitment covers,
%% as dev_location:node/3 reads an operator's request: a query or path key, or
%% any key beside the operator's signature, neither authorises nor shapes it.
authorize_withdrawal_signer(Base, Req, NodeMsg) ->
    Allowed = withdraw_authorized_signers(Base, NodeMsg),
    Committed = committed_withdrawal(Req, NodeMsg),
    Signers = verified_message_signers(Committed, NodeMsg),
    case [Signer || Signer <- Signers, lists:member(Signer, Allowed)] of
        [_ | _] ->
            {ok, Committed};
        [] ->
            withdraw_error(403, <<"AO payment withdrawal request is not signed by the operator.">>)
    end.

committed_withdrawal(Req, NodeMsg) when is_map(Req) ->
    try hb_message:with_only_committed(Req, NodeMsg) of
        {ok, Committed} -> Committed;
        _ -> #{}
    catch
        _:_ -> #{}
    end;
committed_withdrawal(_Req, _NodeMsg) ->
    #{}.

withdraw_authorized_signers(_Base, NodeMsg) ->
    lists:usort(
        [
            Signer
         || Signer <- [normalize_target(
                configured_value(<<"operator">>, operator, undefined, NodeMsg)
            )],
            Signer =/= undefined
        ]
    ).

configured_charge_recipients(NodeMsg) ->
    lists:usort(
        [
            Recipient
         || Recipient <- [
                normalize_target(
                    configured_value(
                        <<"p4-recipient">>,
                        p4_recipient,
                        undefined,
                        NodeMsg
                    )
                ),
                normalize_target(
                    configured_value(
                        <<"operator">>,
                        operator,
                        undefined,
                        NodeMsg
                    )
                )
            ],
            Recipient =/= undefined
        ]
    ).

verified_message_signers(Msg, NodeMsg) ->
    case has_commitments(Msg) of
        true -> verified_message_signers_1(Msg, NodeMsg);
        false -> []
    end.

verified_message_signers_1(Msg, NodeMsg) ->
    try hb_message:verify(Msg, signers, NodeMsg) of
        true ->
            [
                Signer
             || Signer0 <- message_signers(Msg, NodeMsg),
                Signer <- [normalize_target(Signer0)],
                Signer =/= undefined
            ];
        _ -> []
    catch
        _:_ -> []
    end.

has_commitments(Msg) when is_map(Msg) ->
    case direct_get(<<"commitments">>, Msg) of
        Commitments when is_map(Commitments) -> map_size(Commitments) > 0;
        Commitments when is_list(Commitments) -> Commitments =/= [];
        _ -> false
    end;
has_commitments(_) ->
    false.

validate_withdrawal_fields(Base, Req, NodeMsg) ->
    TokenDefault =
        configured_value(
            <<"ao-payment-token">>,
            ao_payment_token,
            ?DEFAULT_AO_TOKEN,
            NodeMsg
        ),
    Recipient = direct_get(<<"recipient">>, Req),
    Quantity0 = direct_get(<<"quantity">>, Req),
    WithdrawID = direct_get(<<"withdraw-id">>, Req),
    case {
        request_scope_matches(<<"token">>, TokenDefault, Req),
        Recipient,
        parse_positive_quantity(Quantity0),
        is_binary(WithdrawID) andalso not missing_value(WithdrawID)
    } of
        {false, _, _, _} ->
            withdraw_error(400, <<"Withdrawal token conflicts with node configuration.">>);
        {true, undefined, _, _} ->
            withdraw_error(400, <<"Missing withdrawal recipient.">>);
        {true, _, {error, _}, _} ->
            withdraw_error(400, <<"Invalid withdrawal quantity.">>);
        {true, _, _, false} ->
            withdraw_error(400, <<"Missing or invalid withdrawal ID.">>);
        {true, _, {ok, Quantity}, true} ->
            AllowedRecipient = allowed_withdraw_recipient(Base, NodeMsg),
            case AllowedRecipient of
                undefined ->
                    payment_import_error(
                        500,
                        <<"AO withdrawal recipient is not configured.">>,
                        missing_withdraw_recipient
                    );
                _ ->
                    case hb_util:human_id(AllowedRecipient) =:=
                        hb_util:human_id(Recipient)
                    of
                        true ->
                            {ok, #{
                                <<"token">> => hb_util:human_id(TokenDefault),
                                <<"recipient">> => hb_util:human_id(Recipient),
                                <<"quantity">> => Quantity,
                                <<"withdraw-id">> => WithdrawID,
                                <<"submit-url">> => submit_url(Base, NodeMsg)
                            }};
                        false ->
                            withdraw_error(
                                403,
                                <<"Withdrawal recipient does not match configured beneficiary.">>
                            )
                    end
            end
    end.

withdraw_secret(NodeMsg) ->
    hb_private:get(
        <<"ao-payment-withdraw-secret">>,
        NodeMsg,
        hb_private:get(<<"withdraw-secret">>, NodeMsg, undefined, NodeMsg),
        NodeMsg
    ).

allowed_withdraw_recipient(_Base, NodeMsg) ->
    configured_value(
        <<"ao-payment-withdraw-recipient">>,
        ao_payment_withdraw_recipient,
        configured_value(
            <<"p4-recipient">>,
            p4_recipient,
            configured_value(
                <<"ao-payment-deposit-address">>,
                ao_payment_deposit_address,
                undefined,
                NodeMsg
            ),
            NodeMsg
        ),
        NodeMsg
    ).

parse_positive_quantity(undefined) ->
    {error, missing};
parse_positive_quantity(Quantity0) ->
    try hb_util:int(Quantity0) of
        Quantity when Quantity > 0 -> {ok, Quantity};
        _ -> {error, invalid}
    catch
        _:_ -> {error, invalid}
    end.

prepare_withdrawal(Withdrawal, NodeMsg) ->
    Opts = wallet_opts(NodeMsg),
    Token = hb_maps:get(<<"token">>, Withdrawal, ?DEFAULT_AO_TOKEN, NodeMsg),
    Recipient = hb_maps:get(<<"recipient">>, Withdrawal, undefined, NodeMsg),
    Quantity = hb_maps:get(<<"quantity">>, Withdrawal, undefined, NodeMsg),
    Item = ar_bundles:sign_item(
        #tx{
            target = hb_util:decode(Token),
            data = <<"1984">>,
            tags = [
                {<<"Data-Protocol">>, <<"ao">>},
                {<<"Variant">>, <<"ao.TN.1">>},
                {<<"Type">>, <<"Message">>},
                {<<"Action">>, <<"Transfer">>},
                {<<"Recipient">>, Recipient},
                {<<"Quantity">>, hb_util:bin(Quantity)},
                {<<"Content-Type">>, <<"text/plain">>},
                {<<"SDK">>, <<"hyperbeam-lapee">>}
            ]
        },
        maps:get(priv_wallet, Opts)
    ),
    MessageID = hb_util:human_id(Item#tx.id),
    Withdrawal#{
        <<"status">> => <<"prepared">>,
        <<"message-id">> => MessageID,
        <<"signed-item">> => Item,
        <<"prepared-at">> => erlang:system_time(millisecond)
    }.

submit_prepared_withdrawal(Prepared, NodeMsg) ->
    Item = hb_maps:get(<<"signed-item">>, Prepared, undefined, NodeMsg),
    case post_legacy_mu(
        hb_maps:get(<<"submit-url">>, Prepared, ?DEFAULT_SUBMIT_URL, NodeMsg),
        Item
    ) of
        {ok, SubmitResult} -> {ok, SubmitResult};
        Error -> Error
    end.

uncertain_withdrawal_error(#{ <<"status">> := <<"unsent">> } = Unsent, Reason) ->
    {error, #{
        <<"status">> => 503,
        <<"body">> =>
            <<"AO withdrawal was not sent: the MU connection failed. A matching retry submits it.">>,
        <<"message-id">> => hb_maps:get(<<"message-id">>, Unsent, undefined, #{}),
        <<"reason">> => format_reason(Reason)
    }};
uncertain_withdrawal_error(Prepared, Reason) ->
    {error, #{
        <<"status">> => 503,
        <<"body">> =>
            <<"AO withdrawal submission outcome is uncertain; automatic resubmission is disabled.">>,
        <<"message-id">> => hb_maps:get(<<"message-id">>, Prepared, undefined, #{}),
        <<"reason">> => format_reason(Reason)
    }}.

post_legacy_mu(SubmitURL0, Item) ->
    SubmitURL = normalize_url(SubmitURL0),
    Body = ar_bundles:serialize(Item),
    application:ensure_all_started(inets),
    application:ensure_all_started(ssl),
    Request = {
        binary_to_list(SubmitURL),
        [{"accept", "application/json"}],
        "application/octet-stream",
        Body
    },
    %% One attempt on a connection of its own. httpc otherwise resends a POST
    %% after a redirect, a Retry-After 503, or the close of a reused keep-alive
    %% connection, and a refused reconnect then hides the delivery. httpc opens
    %% a new connection for any request that sets socket_opts.
    HTTPOptions = [{autoredirect, false}, {autoretry, 0} | http_options()],
    Options = [{body_format, binary}, {socket_opts, [{nodelay, true}]}],
    case httpc:request(post, Request, HTTPOptions, Options) of
        {ok, {{_, Status, _}, _Headers, ResponseBody}}
                when Status >= 200, Status < 300 ->
            {ok, #{
                <<"status">> => Status,
                <<"body">> => ResponseBody
            }};
        {ok, {{_, Status, _}, _Headers, ResponseBody}} ->
            {error, #{
                <<"status">> => Status,
                <<"body">> => ResponseBody
            }};
        {error, Reason} ->
            {error, Reason}
    end.

http_options() ->
    [{timeout, ?HTTP_TIMEOUT_MS}, {connect_timeout, ?HTTP_TIMEOUT_MS}].

submit_url(_Base, NodeMsg) ->
    configured_value(
        <<"ao-payment-submit-url">>,
        ao_payment_submit_url,
        configured_value(
            <<"ao-payment-mu-url">>,
            ao_payment_mu_url,
            ?DEFAULT_SUBMIT_URL,
            NodeMsg
        ),
        NodeMsg
    ).

normalize_url(URL0) ->
    URL = hb_util:bin(URL0),
    case binary:last(URL) of
        $/ -> binary:part(URL, 0, byte_size(URL) - 1);
        _ -> URL
    end.

withdrawal_key(Withdrawal) ->
    hb_util:bin(maps:get(<<"withdraw-id">>, Withdrawal)).

withdraw_error(Status, Body) ->
    {error, #{ <<"status">> => Status, <<"body">> => Body }}.

wallet_opts(GivenNodeMsg) ->
    NodeMsg = hb_http_server:with_node_committer(GivenNodeMsg),
    Wallet =
        case configured_wallet(NodeMsg) of
            not_found ->
                hb:wallet(hb_opts:get(priv_key_location, <<"hyperbeam-key.json">>, NodeMsg));
            FoundWallet ->
                FoundWallet
        end,
    Operator = hb_util:human_id(ar_wallet:to_address(Wallet)),
    NodeMsg#{
        priv_wallet => Wallet,
        <<"priv-wallet">> => Wallet,
        operator => Operator,
        <<"operator">> => Operator
    }.

configured_wallet(Opts) when is_map(Opts) ->
    case maps:get(<<"priv-wallet">>, Opts, not_found) of
        not_found -> maps:get(priv_wallet, Opts, not_found);
        Wallet -> Wallet
    end;
configured_wallet(_Opts) ->
    not_found.

local_node(NodeMsg) ->
    hb_opts:get(
        ao_payment_node,
        <<"http://localhost:", (hb_util:bin(hb_opts:get(port, 8734, NodeMsg)))/binary>>,
        NodeMsg
    ).

ledger_route(Payment, NodeMsg) ->
    Ledger = hb_maps:get(<<"ledger">>, Payment, undefined, NodeMsg),
    case hb_maps:get(
        <<"ledger-path">>,
        Payment,
        configured_ledger_path(NodeMsg),
        NodeMsg
    ) of
        undefined -> <<"/", Ledger/binary, "~process@1.0">>;
        <<>> -> <<"/", Ledger/binary, "~process@1.0">>;
        Path -> normalize_route(Path)
    end.

normalize_route(Path0) ->
    Path = strip_trailing_slash(hb_util:bin(Path0)),
    case Path of
        <<"/", _/binary>> -> Path;
        _ -> <<"/", Path/binary>>
    end.

strip_trailing_slash(<<>>) ->
    <<>>;
strip_trailing_slash(<<"/">>) ->
    <<"/">>;
strip_trailing_slash(Path) ->
    case binary:last(Path) of
        $/ -> binary:part(Path, 0, byte_size(Path) - 1);
        _ -> Path
    end.

ledger_path(_Req, NodeMsg) ->
    configured_ledger_path(NodeMsg).

request_value(Key, Req, Default) ->
    case direct_get(Key, Req) of
        undefined -> Default;
        Value -> Value
    end.

configured_ledger_path(NodeMsg) ->
    configured_value(
        <<"ao-payment-ledger-path">>,
        ao_payment_ledger_path,
        undefined,
        NodeMsg
    ).

configured_value(BinaryKey, AtomKey, Default, NodeMsg) ->
    case direct_get(BinaryKey, NodeMsg) of
        undefined ->
            case direct_get(AtomKey, NodeMsg) of
                undefined -> Default;
                Value -> Value
            end;
        Value ->
            Value
    end.

settlement_timeout_ms(NodeMsg) ->
    positive_int_config(
        <<"ao-payment-settlement-timeout-ms">>,
        ao_payment_settlement_timeout_ms,
        ?DEFAULT_SETTLEMENT_TIMEOUT_MS,
        NodeMsg
    ).

settlement_poll_ms(NodeMsg) ->
    positive_int_config(
        <<"ao-payment-settlement-poll-ms">>,
        ao_payment_settlement_poll_ms,
        ?DEFAULT_SETTLEMENT_POLL_MS,
        NodeMsg
    ).

positive_int_config(BinaryKey, AtomKey, Default, NodeMsg) ->
    int_config(BinaryKey, AtomKey, Default, 1, NodeMsg).

%% @doc Read an integer setting exactly as written: an integer or its decimal
%% digits, at least `Min'. Anything else is refused with an error naming the
%% setting, never replaced by 0 or the default. Unset keeps the default.
int_config(BinaryKey, AtomKey, Default, Min, NodeMsg) ->
    Value = configured_value(BinaryKey, AtomKey, Default, NodeMsg),
    try hb_util:int(Value) of
        Int when Int >= Min -> Int;
        _ -> invalid_setting(BinaryKey, Value)
    catch
        error:_ -> invalid_setting(BinaryKey, Value)
    end.

invalid_setting(Key, Value) ->
    erlang:error({invalid_ao_payment_setting, Key, Value}).

state_path(Kind, Key) ->
    Digest = hb_util:encode(crypto:hash(sha256, term_to_binary(Key))),
    hb_path:to_binary([<<"~ao-payment@1.0">>, <<"state">>, Kind, Digest]).

persistent_state_read(Path, Default, NodeMsg) ->
    Opts = hb_store:scope(NodeMsg, local),
    case hb_opts:get(store, no_viable_store, Opts) of
        no_viable_store ->
            {error, no_viable_store};
        Store ->
            case hb_store:read(Store, Path, Opts) of
                {ok, Encoded} when is_binary(Encoded) ->
                    decode_persistent_state(Encoded);
                not_found ->
                    {ok, Default};
                {error, not_found} ->
                    {ok, Default};
                {error, Reason} ->
                    {error, Reason};
                Other ->
                    {error, {unexpected_store_read, Other}}
            end
    end.

decode_persistent_state(Encoded) ->
    try binary_to_term(Encoded, [safe]) of
        {?STATE_TERM_TAG, Value} -> {ok, Value};
        _ -> {error, invalid_state_format}
    catch
        _:_ -> {error, invalid_state_encoding}
    end.

persistent_state_write(Path, Value, NodeMsg) ->
    Opts = hb_store:scope(NodeMsg, local),
    case hb_opts:get(store, no_viable_store, Opts) of
        no_viable_store ->
            {error, no_viable_store};
        Store ->
            Encoded = term_to_binary({?STATE_TERM_TAG, Value}, [compressed]),
            case hb_store:write(Store, #{ Path => Encoded }, Opts) of
                ok -> ok;
                {error, Reason} -> {error, Reason};
                Other -> {error, {unexpected_store_write, Other}}
            end
    end.

%% @doc Commit a written intent record before the side effect it guards, as
%% `dev_bundler' commits an item before answering its upload. The LMDB store
%% buffers writes until its next timed commit, so a node killed in between
%% would lose the record that makes the side effect happen at most once.
commit_intent(ok, NodeMsg) ->
    Opts = hb_store:scope(NodeMsg, local),
    case hb_store:flush(hb_opts:get(store, no_viable_store, Opts), Opts) of
        ok -> ok;
        {error, Reason} -> {error, Reason};
        Other -> {error, {unexpected_store_flush, Other}}
    end;
commit_intent(Error, _NodeMsg) ->
    Error.

direct_get(Key, Map) when is_map(Map) ->
    maps:get(Key, Map, undefined);
direct_get(_Key, _Map) ->
    undefined.

payment_key(Payment) ->
    <<(hb_maps:get(<<"token">>, Payment, undefined, #{}))/binary, ":",
        (hb_maps:get(<<"message-id">>, Payment, undefined, #{}))/binary>>.

payment_status(Payment) when is_map(Payment) ->
    maps:get(<<"status">>, Payment, <<"imported">>);
payment_status(_) ->
    <<"imported">>.

tag_value(Tags, Name, NodeMsg) ->
    case lists:search(
        fun(Tag) ->
            hb_maps:get(<<"name">>, Tag, undefined, NodeMsg) =:= Name
        end,
        Tags
    ) of
        {value, Tag} -> hb_maps:get(<<"value">>, Tag, undefined, NodeMsg);
        false -> undefined
    end.

%%% Deferred settlement (opt-in: `ao-payment-settle-interval-ms' > 0).
%%%
%%% P4 admission and charges stay on this node. Admission compares the
%%% estimate with the payer's last read ledger balance minus its unsettled
%%% charges and live holds. A charge adds its quantity to the payer's unsettled
%%% total and returns. `settle', which `cron@1.0' calls every interval, moves
%%% each payer's unsettled total into one node-signed ledger `charge', stores
%%% the signed message before pushing it, pushes it, and reads the payer's
%%% balance again. A stored message that was not confirmed is pushed again,
%%% unchanged, on the next run: the ledger's `dedup@1.0' counts a signed
%%% message once. Unsettled totals live in memory: a VM crash loses at most the
%%% charges since the last settle.

deferred_interval(NodeMsg) ->
    int_config(
        <<"ao-payment-settle-interval-ms">>,
        ao_payment_settle_interval_ms,
        0,
        0,
        NodeMsg
    ).

deferred_table() ->
    case ets:whereis(?DEFERRED_TABLE) of
        undefined ->
            Parent = self(),
            Owner =
                spawn(
                    fun() ->
                        Created =
                            try
                                ets:new(
                                    ?DEFERRED_TABLE,
                                    [named_table, public, set,
                                        {write_concurrency, true},
                                        {read_concurrency, true}]
                                ),
                                true
                            catch error:badarg -> false
                            end,
                        Parent ! {self(), table_ready},
                        case Created of
                            true -> receive never -> ok end;
                            false -> ok
                        end
                    end
                ),
            receive {Owner, table_ready} -> ok after 5000 -> ok end,
            ?DEFERRED_TABLE;
        _ ->
            ?DEFERRED_TABLE
    end.

deferred_counter(Key) ->
    case ets:lookup(deferred_table(), Key) of
        [{_, N}] when is_integer(N) -> N;
        _ -> 0
    end.

deferred_add(Key, N) ->
    ets:update_counter(deferred_table(), Key, N, {Key, 0}).

now_ms() -> erlang:system_time(millisecond).

%% Unsettled = charges not yet in a batch + batches not yet reflected in the
%% cached balance.
deferred_unsettled(Route, Account) ->
    deferred_counter({pending_total, Route, Account})
        + deferred_counter({inflight, Route, Account}).

deferred_balance(Base, LedgerPath, Account, Req, NodeMsg) ->
    Route = normalize_route(LedgerPath),
    ensure_deferred_settler(LedgerPath, NodeMsg),
    case deferred_cached_balance(Route, LedgerPath, Account, NodeMsg) of
        {ok, Balance} ->
            Unsettled = deferred_unsettled(Route, Account),
            Held = deferred_counter({held, Route, Account}),
            Available = erlang:max(0, Balance - Unsettled - Held),
            case reservation_request(Account, Req, NodeMsg) of
                none -> {ok, Available};
                invalid -> {ok, 0};
                {ok, Key} ->
                    deferred_hold(
                        Base, Route, Account, Key, Balance - Unsettled,
                        Available, NodeMsg
                    )
            end;
        Error ->
            Error
    end.

%% A hold is taken only when the full reservation fits: below it P4 refuses
%% the admission, and a hold for a refused request would only block credit.
%% A hold records its owner (the request's handler process), so a hold whose
%% request never reached a charge is released when that process is gone.
deferred_hold(Base, Route, Account, Key, Spendable, Available, NodeMsg) ->
    T = deferred_table(),
    HoldKey = {hold, Route, Account, Key},
    case ets:lookup(T, HoldKey) of
        [{_, {Amount, _Expires, _Owner}}] ->
            {ok, Amount};
        [] ->
            case reservation_amount(Base, NodeMsg) of
                0 ->
                    {ok, Available};
                Cap when Available < Cap ->
                    %% Holds of requests that ended unpriced (no charge) are
                    %% released here before refusing, not only at settle.
                    case deferred_prune_dead_holds(Route, Account) of
                        0 ->
                            {ok, Available};
                        _Released ->
                            Held = deferred_counter({held, Route, Account}),
                            deferred_hold(
                                Base, Route, Account, Key, Spendable,
                                erlang:max(0, Spendable - Held), NodeMsg
                            )
                    end;
                Cap ->
                    Held = deferred_add({held, Route, Account}, Cap),
                    case Spendable - Held >= 0 of
                        true ->
                            Expires = now_ms() + reservation_ttl_ms(NodeMsg),
                            case ets:insert_new(T, {HoldKey, {Cap, Expires, self()}}) of
                                true ->
                                    deferred_release_own_hold(Route, Account),
                                    put({?DEFERRED_TABLE, hold, Route, Account}, Key),
                                    {ok, Cap};
                                false ->
                                    deferred_add({held, Route, Account}, -Cap),
                                    [{_, {Existing, _, _}}] = ets:lookup(T, HoldKey),
                                    {ok, Existing}
                            end;
                        false ->
                            %% Another admission took the credit first.
                            deferred_add({held, Route, Account}, -Cap),
                            {ok, erlang:max(0, Spendable - (Held - Cap))}
                    end
            end
    end.

deferred_prune_dead_holds(Route, Account) ->
    T = deferred_table(),
    Now = now_ms(),
    lists:foldl(
        fun({K, {Amount, Expires, Owner}}, Acc) ->
                case Expires < Now orelse not is_process_alive(Owner) of
                    true ->
                        case ets:take(T, K) of
                            [_] -> deferred_add({held, Route, Account}, -Amount), Acc + Amount;
                            [] -> Acc
                        end;
                    false -> Acc
                end;
           (_, Acc) -> Acc
        end,
        0,
        ets:match_object(T, {{hold, Route, Account, '_'}, '_'})
    ).

%% Release the hold this process took for its previous request, if any.
deferred_release_own_hold(Route, Account) ->
    case erase({?DEFERRED_TABLE, hold, Route, Account}) of
        undefined -> ok;
        Key -> deferred_release_hold(Route, Account, Key)
    end.

deferred_release_hold(_Route, _Account, undefined) ->
    ok;
deferred_release_hold(Route, Account, Key) ->
    case ets:take(deferred_table(), {hold, Route, Account, Key}) of
        [{_, {Amount, _, _}}] -> deferred_add({held, Route, Account}, -Amount), ok;
        [] -> ok
    end.

deferred_cached_balance(Route, LedgerPath, Account, NodeMsg) ->
    T = deferred_table(),
    ets:insert(T, {{active, Route, Account}, now_ms()}),
    Gen = deferred_counter(balance_generation),
    case ets:lookup(T, {balance, Route, Account}) of
        [{_, {Balance, Gen}}] ->
            {ok, Balance};
        _ ->
            %% A read that started before a top-up must not be cached after
            %% it: the value carries the generation it was read under.
            case read_p4_ledger_balance_at(
                LedgerPath, Account, ledger_resolve_opts(NodeMsg)
            ) of
                {ok, Balance} ->
                    ets:insert(T, {{balance, Route, Account}, {Balance, Gen}}),
                    {ok, Balance};
                Error ->
                    Error
            end
    end.

deferred_charge(LedgerPath, Account, Recipient, Quantity, Req, NodeMsg) ->
    T = deferred_table(),
    Route = normalize_route(LedgerPath),
    ensure_deferred_settler(LedgerPath, NodeMsg),
    Key = request_key(direct_get(<<"request">>, Req), NodeMsg),
    Fresh =
        case Key of
            undefined -> true;
            _ ->
                ets:insert_new(
                    T,
                    {{charged, Route, Key}, now_ms() + reservation_ttl_ms(NodeMsg)}
                )
        end,
    case Fresh of
        false ->
            {ok, #{
                <<"status">> => <<"already-charged">>,
                <<"quantity">> => Quantity
            }};
        true ->
            %% The leg has run, so it owes its price. Admission bounds how
            %% far a payer can go past its balance; the ledger keeps the debt.
            deferred_add({pending, Route, Account, Recipient}, Quantity),
            deferred_add({pending_total, Route, Account}, Quantity),
            deferred_release_hold(Route, Account, Key),
            deferred_release_own_hold(Route, Account),
            ets:insert(T, {{active, Route, Account}, now_ms()}),
            {ok, #{
                <<"status">> => <<"accrued">>,
                <<"quantity">> => Quantity
            }}
    end.

%% Boot and watchdog. `start/3' (an `on.start' hook) waits for the HTTP
%% server, reloads stored batches as unsettled and asks cron@1.0 to call
%% settle every interval. Without the hook, the first admission does the same.
%% An admission that finds no settle for 3 intervals registers cron again.
ensure_deferred_settler(LedgerPath, NodeMsg) ->
    T = deferred_table(),
    Route = normalize_route(LedgerPath),
    case ets:member(T, {booted, Route}) of
        false ->
            deferred_boot(LedgerPath, NodeMsg, true);
        true ->
            Interval = deferred_interval(NodeMsg),
            Now = now_ms(),
            Last = erlang:max(
                deferred_time({last_settle, Route}),
                deferred_time({cron_registered, Route})
            ),
            case Now - Last > 3 * Interval of
                true -> deferred_register_cron(Route, NodeMsg);
                false -> ok
            end
    end.

deferred_time(Key) ->
    case ets:lookup(deferred_table(), Key) of
        [{_, Ms}] when is_integer(Ms) -> Ms;
        _ -> 0
    end.

%% Reload stored batches (once per VM and ledger) and register the cron.
deferred_boot(LedgerPath, NodeMsg, RegisterCron) ->
    T = deferred_table(),
    Route = normalize_route(LedgerPath),
    case ets:insert_new(T, {{booted, Route}, now_ms()}) of
        false ->
            ok;
        true ->
            %% Batches stored before a restart are unsettled until pushed.
            case deferred_outbox_read(Route, NodeMsg) of
                {ok, #{ <<"batches">> := Batches }} ->
                    lists:foreach(
                        fun(#{ <<"account">> := A, <<"quantity">> := Q }) ->
                            deferred_add({inflight, Route, A}, Q)
                        end,
                        Batches
                    );
                _ ->
                    ok
            end,
            case RegisterCron of
                true -> deferred_register_cron(Route, NodeMsg);
                false -> ok
            end
    end.

deferred_register_cron(Route, NodeMsg) ->
    ets:insert(deferred_table(), {{cron_registered, Route}, now_ms()}),
    Interval = deferred_interval(NodeMsg),
    CronReq = #{
        <<"path">> => <<"every">>,
        <<"interval">> =>
            <<(integer_to_binary(Interval))/binary, "-milliseconds">>,
        <<"cron-path">> => <<"/~", (device_name())/binary, "/settle">>,
        <<"settle-authority">> => settle_authority(NodeMsg)
    },
    spawn(
        fun() ->
            Res = hb_ao:resolve(#{ <<"device">> => <<"cron@1.0">> }, CronReq, NodeMsg),
            ?event(payment, {ao_payment_settler_registered, Res})
        end
    ),
    ok.

%% @doc `on.start' hook: boot deferred settlement once the server is up.
%% The node message is returned unchanged.
start(Base, Req, NodeMsg) ->
    Body = direct_get(<<"body">>, Req),
    case is_start_hook_caller(Req, NodeMsg) of
        true ->
            try start_boot(Base, Body, NodeMsg)
            catch Class:Reason -> ?event(warning, {ao_payment_start_hook_failed, Class, Reason})
            end;
        false ->
            ok
    end,
    {ok, #{ <<"body">> => Body }}.

%% The kernel runs `on.start' before the node's HTTP server exists, so its
%% node message has no server reference. A request from the wire always has
%% one. A kernel that marks hook calls (`priv/hook-caller', as p4 checks) is
%% also accepted.
is_start_hook_caller(Req, NodeMsg) ->
    hb_private:get(<<"hook-caller">>, Req, not_found, NodeMsg) =:= <<"kernel">>
        orelse hb_opts:get(http_server, no_server_ref, NodeMsg) =:= no_server_ref.

start_boot(_Base, Body, NodeMsg) ->
    BootOpts = case is_map(Body) of true -> Body; false -> NodeMsg end,
    case {deferred_interval(BootOpts), configured_ledger_path(BootOpts)} of
        {Interval, LedgerPath} when Interval > 0, LedgerPath =/= undefined ->
            Wallet = hb_opts:get(priv_wallet, no_wallet, BootOpts),
            ServerID = hb_util:human_id(ar_wallet:to_address(Wallet)),
            deferred_table(),
            spawn(fun() -> boot_when_serving(ServerID, LedgerPath, 1200) end);
        _ ->
            ok
    end.

boot_when_serving(_ServerID, _LedgerPath, 0) ->
    ?event(warning, {ao_payment_boot_gave_up, server_not_serving});
boot_when_serving(ServerID, LedgerPath, Tries) ->
    Opts = try cowboy:get_env(ServerID, node_msg, no_node_msg) catch _:_ -> no_node_msg end,
    case is_map(Opts) of
        true -> deferred_boot(LedgerPath, Opts, true);
        false -> timer:sleep(250), boot_when_serving(ServerID, LedgerPath, Tries - 1)
    end.

device_name() -> <<"ao-payment@1.13">>.

%% Settle is refused unless the request carries a message signed by this
%% node (the cron request carries one; it never leaves the node).
settle_authority(NodeMsg) ->
    hb_message:commit(#{ <<"ao-payment">> => <<"settle">> }, wallet_opts(NodeMsg)).

%% An operator may also settle with a request it signs (as for withdraw).
settle_authorized(Req, NodeMsg) ->
    NodeAddress = normalize_target(maps:get(operator, wallet_opts(NodeMsg))),
    Allowed = lists:usort([NodeAddress | withdraw_authorized_signers(#{}, NodeMsg)]),
    SignedBy = fun(Msg) ->
        [S || S <- verified_message_signers(Msg, NodeMsg), lists:member(S, Allowed)] =/= []
    end,
    %% Over HTTP the token arrives as a nested message, possibly not yet
    %% loaded; its own commitment survives the request's encoding.
    Token = case direct_get(<<"settle-authority">>, Req) of
        undefined -> undefined;
        Raw ->
            try hb_cache:ensure_all_loaded(Raw, NodeMsg)
            catch _:_ -> undefined
            end
    end,
    case Token of
        T when is_map(T) ->
            direct_get(<<"ao-payment">>, T) =:= <<"settle">> andalso SignedBy(T);
        _ ->
            has_commitments(Req) andalso SignedBy(Req)
    end.

deferred_outbox_path(Route) -> state_path(<<"settlement-outbox">>, Route).

deferred_outbox_read(Route, NodeMsg) ->
    persistent_state_read(
        deferred_outbox_path(Route),
        #{ <<"seq">> => 0, <<"batches">> => [] },
        NodeMsg
    ).

deferred_outbox_write(Route, Outbox, NodeMsg) ->
    case outbox_write_fault() of
        true -> {error, injected_outbox_write_fault};
        false ->
            commit_intent(
                persistent_state_write(deferred_outbox_path(Route), Outbox, NodeMsg),
                NodeMsg
            )
    end.

outbox_write_fault() -> test_fault(ao_payment_outbox_write_fault).

-ifdef(TEST).
test_fault(Name) -> get(Name) =:= true.
-else.
test_fault(_Name) -> false.
-endif.

%% @doc Settle every payer's unsettled charges: one ledger charge per payer
%% and recipient per run. Only this node may call it (cron@1.0 does), at most
%% once per half interval.
settle(Base, Req, NodeMsg) ->
    case {deferred_interval(NodeMsg), ledger_path(Base, NodeMsg)} of
        {0, _} ->
            withdraw_error(404, <<"Deferred settlement is off.">>);
        {_, undefined} ->
            payment_import_error(
                500, <<"Missing AO payment ledger path.">>, missing_ledger_path
            );
        {Interval, LedgerPath} ->
            case settle_authorized(Req, NodeMsg) of
                false ->
                    withdraw_error(403, <<"Only this node settles.">>);
                true ->
                    Route = normalize_route(LedgerPath),
                    Lock = {{?MODULE, node(), settle, Route}, self()},
                    case global:trans(
                        Lock,
                        fun() ->
                            case now_ms() - deferred_time({last_settle, Route})
                                    < Interval div 2 of
                                true -> {ok, #{ <<"status">> => <<"too-soon">> }};
                                false -> settle_locked(LedgerPath, Route, NodeMsg)
                            end
                        end,
                        [node()],
                        0
                    ) of
                        aborted -> {ok, #{ <<"status">> => <<"busy">> }};
                        Result -> Result
                    end
            end
    end.

ledger_current_slot(LedgerPath, NodeMsg) ->
    case test_fault(ao_payment_slot_fault) of
        true -> undefined;
        false -> ledger_current_slot_read(LedgerPath, NodeMsg)
    end.

ledger_current_slot_read(LedgerPath, NodeMsg) ->
    try
        {ok, Raw} = hb_ao:resolve(
            #{ <<"path">> => <<(normalize_route(LedgerPath))/binary, "/slot/current">> },
            ledger_resolve_opts(NodeMsg)
        ),
        hb_util:int(Raw)
    catch _:_ -> undefined
    end.

settle_locked(LedgerPath, Route, NodeMsg) ->
    T = deferred_table(),
    Started = now_ms(),
    ets:insert(T, {{last_settle, Route}, Started}),
    case deferred_outbox_read(Route, NodeMsg) of
        {error, Reason} ->
            payment_import_error(
                500, <<"Unable to read the settlement outbox.">>, Reason
            );
        {ok, Outbox0} ->
            %% 1. Cut a batch for each payer with unsettled charges, unless
            %% that payer still has a stored batch: its charges keep accruing.
            Kept = [maps:get(<<"account">>, B) || B <- maps:get(<<"batches">>, Outbox0),
                maps:get(<<"status">>, B, <<"stored">>) =/= <<"refused">>],
            %% Without the ledger's current slot a batch could not be proven
            %% cheaply later, so no batch is cut this run.
            SlotBefore = ledger_current_slot(LedgerPath, NodeMsg),
            Snapshot = case SlotBefore of
                undefined -> [];
                _ ->
                    [{K, Q}
                     || {{pending, _, Account, _} = K, Q} <-
                            ets:match_object(T, {{pending, Route, '_', '_'}, '_'}),
                        Q > 0,
                        not lists:member(Account, Kept)]
            end,
            %% A payer whose batch cannot be signed keeps its charges pending.
            {Outbox1, NewBatches, Moved} =
                lists:foldl(
                    fun({{pending, _, Account, Recipient}, Q} = Entry, {OB, New, Mv}) ->
                        Seq = maps:get(<<"seq">>, OB) + 1,
                        Batch0 = #{
                            <<"batch">> => Seq,
                            <<"account">> => Account,
                            <<"recipient">> => Recipient,
                            <<"quantity">> => Q
                        },
                        case batch_message(Batch0, NodeMsg) of
                            Msg when is_map(Msg) ->
                                Batch = Batch0#{
                                    <<"ledger-slot-before">> => SlotBefore,
                                    <<"message">> => Msg
                                },
                                {OB#{
                                    <<"seq">> => Seq,
                                    <<"batches">> => maps:get(<<"batches">>, OB) ++ [Batch]
                                }, [Batch | New], [Entry | Mv]};
                            SignError ->
                                ?event(payment, {settle_batch_not_signed, Account, SignError}),
                                {OB, New, Mv}
                        end
                    end,
                    {Outbox0, [], []},
                    Snapshot
                ),
            %% 2. Store the signed batches. Only then do the charges count as
            %% in flight; a failed write leaves every counter as it was.
            case NewBatches of
                [] -> settle_push(LedgerPath, Route, Outbox1, 0, Started, NodeMsg);
                _ ->
                    case deferred_outbox_write(Route, Outbox1, NodeMsg) of
                        ok ->
                            lists:foreach(
                                fun({{pending, _, Account, _} = K, Q}) ->
                                    deferred_add(K, -Q),
                                    deferred_add({pending_total, Route, Account}, -Q),
                                    deferred_add({inflight, Route, Account}, Q)
                                end,
                                Moved
                            ),
                            settle_push(
                                LedgerPath, Route, Outbox1, length(NewBatches),
                                Started, NodeMsg
                            );
                        {error, WriteError} ->
                            payment_import_error(
                                500, <<"Unable to store the settlement batches.">>, WriteError
                            )
                    end
            end
    end.

batch_message(#{ <<"account">> := A, <<"recipient">> := R,
        <<"quantity">> := Q, <<"batch">> := Seq }, NodeMsg) ->
    case test_fault(ao_payment_batch_sign_fault) orelse
            configured_payment_ledger(configured_ledger_path(NodeMsg), NodeMsg) of
        true ->
            {error, injected_batch_sign_fault};
        {ok, Ledger} when ?IS_ID(Ledger) ->
            %% The batch number makes two equal batches different messages.
            hb_message:commit(
                #{
                    <<"target">> => Ledger,
                    <<"path">> => <<"charge">>,
                    <<"account">> => A,
                    <<"recipient">> => R,
                    <<"quantity">> => Q,
                    <<"batch">> => Seq
                },
                wallet_opts(NodeMsg)
            );
        Other ->
            {error, {ledger_identity_unavailable, format_reason(Other)}}
    end.

%% A batch is paid only when the ledger's own history shows its debit (1.12's
%% proof rule). A batch already in the ledger's schedule is never pushed again.
%% A batch the ledger scheduled but did not apply is kept as `refused' and its
%% credit stays held; it is not pushed again.
settle_batch(LedgerPath, #{ <<"message">> := Msg, <<"account">> := A,
        <<"recipient">> := R, <<"quantity">> := Q } = B, NodeMsg) when is_map(Msg) ->
    Opts = ledger_resolve_opts(NodeMsg),
    ID = hb_util:human_id(hb_message:id(Msg, signed, Opts)),
    From = maps:get(<<"ledger-slot-before">>, B, -1) + 1,
    Entry = #{ <<"ledger-charge">> => Msg,
        <<"ledger-slot-before">> => maps:get(<<"ledger-slot-before">>, B, -1) },
    Proof = fun() -> confirm_charge_debit(A, R, Q, Entry, undefined, NodeMsg) end,
    Verdict = fun
        (ok) -> done;
        ({error, {ledger_debit_not_confirmed, {ledger_charge_not_applied, _, _}}}) -> refused;
        ({error, Reason}) -> {keep, Reason}
    end,
    case maps:get(<<"status">>, B, <<"stored">>) of
        <<"refused">> ->
            refused;
        _ ->
            case ledger_charge_slot(LedgerPath, ID, From, Opts) of
                {ok, _Slot} ->
                    Verdict(Proof());
                {error, {ledger_charge_not_scheduled, _}} ->
                    case apply_ledger_charge(#{}, LedgerPath, Msg, NodeMsg) of
                        {ok, _Reply} -> Verdict(Proof());
                        PushError -> {keep, PushError}
                    end;
                {error, Reason} ->
                    {keep, Reason}
            end
    end;
settle_batch(_LedgerPath, _B, _NodeMsg) ->
    {keep, unsigned_batch}.

settle_push(LedgerPath, Route, Outbox, New, Started, NodeMsg) ->
    {Done, Kept, Refused} =
        lists:foldl(
            fun(B, {D, K, Rf}) ->
                case settle_batch(LedgerPath, B, NodeMsg) of
                    done -> {[B | D], K, Rf};
                    refused -> {D, [B#{ <<"status">> => <<"refused">> } | K], Rf + 1};
                    {keep, Reason} ->
                        ?event(payment, {settle_batch_kept, maps:get(<<"batch">>, B), Reason}),
                        {D, [B | K], Rf}
                end
            end,
            {[], [], 0},
            maps:get(<<"batches">>, Outbox)
        ),
    case Done =:= [] andalso Refused =:= 0 of
        true -> ok;
        false ->
            case deferred_outbox_write(
                    Route, Outbox#{ <<"batches">> => lists:reverse(Kept) }, NodeMsg) of
                ok -> ok;
                WErr -> ?event(payment, {settle_outbox_write_failed, WErr})
            end
    end,
    %% 3. Read every active payer's balance again. A paid batch stops counting
    %% as unsettled only once the balance that includes it is cached.
    Refreshed = settle_refresh(LedgerPath, Route, Done, NodeMsg),
    settle_expire(Route),
    {ok, #{
        <<"status">> => <<"settled">>,
        <<"new-batches">> => New,
        <<"pushed">> => length(Done),
        <<"pushed-quantity">> =>
            lists:sum([maps:get(<<"quantity">>, B) || B <- Done]),
        <<"kept">> => length(Kept),
        <<"refused">> => length([B || #{ <<"status">> := <<"refused">> } = B <- Kept]),
        <<"refreshed">> => Refreshed,
        <<"duration-ms">> => now_ms() - Started
    }}.

settle_refresh(LedgerPath, Route, Done, NodeMsg) ->
    T = deferred_table(),
    Now = now_ms(),
    Accounts =
        lists:usort(
            [A || [A] <- ets:match(T, {{active, Route, '$1'}, '_'})]
            ++ [maps:get(<<"account">>, B) || B <- Done]
        ),
    lists:foldl(
        fun(Account, N) ->
            Gen = deferred_counter(balance_generation),
            case read_p4_ledger_balance_at(
                LedgerPath, Account, ledger_resolve_opts(NodeMsg)
            ) of
                {ok, Balance} ->
                    ets:insert(T, {{balance, Route, Account}, {Balance, Gen}}),
                    settle_release_inflight(Route, Account, Done),
                    case ets:lookup(T, {active, Route, Account}) of
                        [{_, Seen}] when Now - Seen > 600000 ->
                            case deferred_unsettled(Route, Account) of
                                0 ->
                                    ets:delete(T, {active, Route, Account}),
                                    ets:delete(T, {balance, Route, Account});
                                _ -> ok
                            end;
                        _ -> ok
                    end,
                    N + 1;
                Err ->
                    %% The next admission reads the balance itself.
                    ets:delete(T, {balance, Route, Account}),
                    settle_release_inflight(Route, Account, Done),
                    ?event(payment, {settle_refresh_failed, Account, Err}),
                    N
            end
        end,
        0,
        Accounts
    ).

settle_release_inflight(Route, Account, Done) ->
    case lists:sum([Q || #{ <<"account">> := A, <<"quantity">> := Q } <- Done,
            A =:= Account]) of
        0 -> ok;
        Pushed -> deferred_add({inflight, Route, Account}, -Pushed), ok
    end.

settle_expire(Route) ->
    T = deferred_table(),
    Now = now_ms(),
    lists:foreach(
        fun({{hold, _, Account, _} = K, {Amount, Expires, Owner}}) ->
                case Expires < Now orelse not is_process_alive(Owner) of
                    true ->
                        case ets:take(T, K) of
                            [_] -> deferred_add({held, Route, Account}, -Amount);
                            [] -> ok
                        end;
                    false -> ok
                end;
           (_) -> ok
        end,
        ets:match_object(T, {{hold, Route, '_', '_'}, '_'})
    ),
    ets:select_delete(
        T,
        [{{{charged, Route, '_'}, '$1'}, [{'<', '$1', Now}], [true]},
         {{{pending, Route, '_', '_'}, 0}, [], [true]},
         {{{pending_total, Route, '_'}, 0}, [], [true]},
         {{{held, Route, '_'}, 0}, [], [true]},
         {{{inflight, Route, '_'}, 0}, [], [true]}]
    ),
    ok.

%% A top-up through `ingest' is visible on the next admission.
deferred_forget_balances() ->
    case ets:whereis(?DEFERRED_TABLE) of
        undefined -> ok;
        _ -> deferred_add(balance_generation, 1), ok
    end.

-ifdef(TEST).
verify_result_requires_debit_and_credit_test() ->
    Expected = #{
        <<"token">> => <<"ao-token">>,
        <<"message-id">> => <<"message-id">>,
        <<"ledger">> => <<"ledger">>,
        <<"deposit-address">> => <<"node-address">>,
        <<"sender">> => <<"sender">>,
        <<"quantity">> => <<"1">>,
        <<"requested-recipient">> => undefined
    },
    Debit = #{
        <<"Target">> => <<"sender">>,
        <<"Tags">> => [
            #{<<"name">> => <<"Action">>, <<"value">> => <<"Debit-Notice">>},
            #{<<"name">> => <<"Recipient">>, <<"value">> => <<"node-address">>},
            #{<<"name">> => <<"Quantity">>, <<"value">> => <<"1">>}
        ]
    },
    Credit = #{
        <<"Target">> => <<"node-address">>,
        <<"Tags">> => [
            #{<<"name">> => <<"Action">>, <<"value">> => <<"Credit-Notice">>},
            #{<<"name">> => <<"Sender">>, <<"value">> => <<"sender">>},
            #{<<"name">> => <<"Quantity">>, <<"value">> => <<"1">>}
        ]
    },
    ?assertMatch(
        {ok, #{ <<"recipient">> := <<"sender">>, <<"quantity">> := <<"1">> }},
        verify_result(#{<<"raw">> => #{<<"Messages">> => [Debit, Credit]}}, Expected, #{})
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 402 }},
        verify_result(#{<<"raw">> => #{<<"Messages">> => [Credit]}}, Expected, #{})
    ).

verify_rejects_missing_required_fields_test() ->
    ?assertMatch(
        {error, #{ <<"status">> := 500 }},
        verify(#{}, #{ <<"message-id">> => <<"message-id">> }, #{})
    ).

configured_payment_scope_rejects_request_override_test() ->
    Opts = #{
        <<"ao-payment-token">> => <<"configured-token">>,
        <<"ao-payment-ledger">> => <<"configured-ledger">>,
        <<"ao-payment-deposit-address">> => <<"configured-deposit">>,
        <<"ao-payment-ledger-path">> => <<"/configured-ledger~process@1.0">>
    },
    ?assertMatch(
        {ok, _, _, _, <<"/configured-ledger~process@1.0">>},
        configured_payment_scope(
            #{
                <<"token">> => <<"configured-token">>,
                <<"ledger">> => <<"configured-ledger">>,
                <<"deposit-address">> => <<"configured-deposit">>,
                <<"ledger-path">> => <<"/configured-ledger~process@1.0">>
            },
            Opts
        )
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 400, <<"field">> := <<"deposit-address">> }},
        configured_payment_scope(
            #{<<"deposit-address">> => <<"caller-controlled-address">>},
            Opts
        )
    ).

%% Both ledger route forms name the same node process: the README form
%% `/~node-process@1.0/<name>' and the shipped `/<name>~node-process@1.0'.
derive_ledger_id_accepts_documented_and_shipped_paths_test_() ->
    {timeout, 30, fun() ->
        Store = hb_test_utils:test_store(hb_store_volatile, <<"ledger-id">>),
        hb_store:start(Store),
        Wallet = ar_wallet:new(),
        Name = <<"ledger-id-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
        Opts = #{
            store => Store, <<"store">> => Store,
            priv_wallet => Wallet, <<"priv-wallet">> => Wallet,
            <<"node-processes">> => #{ Name => #{
                <<"device">> => <<"process@1.0">>,
                <<"execution-device">> => <<"lua@5.3a">>,
                <<"scheduler-device">> => <<"scheduler@1.0">>,
                <<"module">> => #{ <<"content-type">> => <<"text/x-lua">>,
                    <<"body">> => <<"function compute(base) return \"ok\", base end">> }
            }}
        },
        {ok, Ledger} =
            hb_ao:resolve(#{ <<"device">> => <<"node-process@1.0">> }, Name, Opts),
        ID = hb_util:human_id(hb_message:id(Ledger, signed, Opts)),
        Documented = <<"/~node-process@1.0/", Name/binary>>,
        Shipped = <<"/", Name/binary, "~node-process@1.0">>,
        ?assertEqual({ok, ID}, derive_ledger_id(Shipped, Opts)),
        ?assertEqual({ok, ID}, derive_ledger_id(Documented, Opts)),
        Deposit = hb_util:encode(crypto:strong_rand_bytes(32)),
        ?assertMatch({ok, _, ID, Deposit, Documented},
            configured_payment_scope(#{}, Opts#{
                <<"ao-payment-deposit-address">> => Deposit,
                <<"ao-payment-ledger-path">> => Documented
            }))
    end}.

%% The shipped bootstrap sets `ao-payment-ledger' and `ao-payment-ledger-path'
%% from the same process, with the path `/~node-process@1.0/ledger'. A
%% different explicit ledger is refused, and the error names both settings.
payment_scope_requires_ledger_id_to_match_ledger_path_test_() ->
    {timeout, 30, fun() ->
        Store = hb_test_utils:test_store(hb_store_volatile,
            <<"ledger-pair-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>),
        hb_store:start(Store),
        Wallet = ar_wallet:new(),
        Opts = #{
            store => Store, <<"store">> => Store,
            priv_wallet => Wallet, <<"priv-wallet">> => Wallet,
            <<"ao-payment-deposit-address">> => hb_util:encode(crypto:strong_rand_bytes(32)),
            <<"node-processes">> => #{ <<"ledger">> => #{
                <<"device">> => <<"process@1.0">>,
                <<"execution-device">> => <<"lua@5.3a">>,
                <<"scheduler-device">> => <<"scheduler@1.0">>,
                <<"module">> => #{ <<"content-type">> => <<"text/x-lua">>,
                    <<"body">> => <<"function compute(base) return \"ok\", base end">> }
            }}
        },
        {ok, Process} =
            hb_ao:resolve(#{ <<"device">> => <<"node-process@1.0">> }, <<"ledger">>, Opts),
        ID = hb_util:human_id(hb_message:id(Process, signed, Opts)),
        Path = <<"/~node-process@1.0/ledger">>,
        ?assertMatch({ok, _, ID, _, Path}, configured_payment_scope(#{}, Opts#{
            <<"ao-payment-ledger">> => ID, <<"ao-payment-ledger-path">> => Path })),
        Direct = <<"/", ID/binary, "~process@1.0">>,
        ?assertMatch({ok, _, ID, _, Direct}, configured_payment_scope(#{}, Opts#{
            <<"ao-payment-ledger">> => ID, <<"ao-payment-ledger-path">> => Direct })),
        Other = hb_util:encode(crypto:strong_rand_bytes(32)),
        Refused = configured_payment_scope(#{}, Opts#{
            <<"ao-payment-ledger">> => Other, <<"ao-payment-ledger-path">> => Path }),
        ?assertMatch({error, #{ <<"status">> := 500 }}, Refused),
        {error, #{ <<"reason">> := Reason }} = Refused,
        [?assertNotEqual(nomatch, binary:match(Reason, Part))
            || Part <- [<<"ao-payment-ledger ">>, <<"ao-payment-ledger-path">>, Other, Path]]
    end}.

ledger_mismatch_mainnet_mock(Deposit, ID, Sender, Qty) ->
    hb_mock_server:start([{"/[...]", mainnet, fun(Req) ->
        Path = maps:get(<<"path">>, Req, <<>>),
        case binary:match(Path, <<"/schedule">>) of
            nomatch ->
                {200, hb_json:encode(#{ <<"raw">> => #{ <<"Messages">> => [
                    #{ <<"Target">> => Sender, <<"Tags">> => [
                        tag(<<"Action">>, <<"Debit-Notice">>),
                        tag(<<"Recipient">>, Deposit), tag(<<"Quantity">>, Qty)] },
                    #{ <<"Target">> => Deposit, <<"Tags">> => [
                        tag(<<"Action">>, <<"Credit-Notice">>),
                        tag(<<"Sender">>, Sender), tag(<<"Quantity">>, Qty)] }
                ]}})};
            _ ->
                {200, hb_json:encode(#{ <<"edges">> => [#{ <<"node">> => #{
                    <<"message">> => #{ <<"Id">> => ID, <<"Tags">> => [
                        tag(<<"Action">>, <<"Transfer">>),
                        tag(<<"Recipient">>, Deposit), tag(<<"Quantity">>, Qty)] },
                    <<"assignment">> => #{ <<"Tags">> => [tag(<<"Nonce">>, <<"7">>)] }
                }}]})}
        end
    end}]).

ingest_refuses_ledger_id_that_is_not_the_ledger_path_test_() ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(inets),
        Store = hb_test_utils:test_store(hb_store_volatile, <<"ledger-mismatch">>),
        hb_store:start(Store),
        Wallet = ar_wallet:new(),
        Node = hb_util:human_id(ar_wallet:to_address(Wallet)),
        Token = hb_util:encode(crypto:strong_rand_bytes(32)),
        Alice = hb_util:encode(crypto:strong_rand_bytes(32)),
        ID = hb_util:encode(crypto:strong_rand_bytes(32)),
        {ok, MockURL, Mock} = ledger_mismatch_mainnet_mock(Node, ID, Alice, <<"25">>),
        Name = <<"ledger-mismatch-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
        LedgerPath = <<"/~node-process@1.0/", Name/binary>>,
        HBRoot = filename:dirname(filename:dirname(code:which(hb))),
        {ok, TokenScript} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
        URL = hb_http_server:start_node(#{
            store => Store, <<"store">> => Store,
            priv_wallet => Wallet, <<"priv-wallet">> => Wallet,
            <<"operator">> => Node, <<"port">> => 0,
            <<"ao-payment-token">> => Token,
            <<"ao-payment-deposit-address">> => Node,
            <<"ao-payment-ledger-path">> => LedgerPath,
            % Explicit ledger identity naming a different process.
            <<"ao-payment-ledger">> => hb_util:encode(crypto:strong_rand_bytes(32)),
            <<"ao-payment-mainnet-url">> => MockURL,
            <<"ao-payment-settlement-timeout-ms">> => 3000,
            <<"ao-payment-settlement-poll-ms">> => 50,
            <<"node-processes">> => #{ Name => #{
                <<"device">> => <<"process@1.0">>,
                <<"execution-device">> => <<"lua@5.3a">>,
                <<"scheduler-device">> => <<"scheduler@1.0">>,
                <<"module">> => [#{ <<"content-type">> => <<"text/x-lua">>,
                    <<"name">> => <<"token.lua">>, <<"body">> => TokenScript }],
                <<"balance">> => #{ <<"seed">> => 1 },
                <<"admin">> => Node,
                <<"token">> => Token
            }}
        }),
        Opts = (hb_http_server:get_opts())#{
            <<"ao-payment-node">> => strip_trailing_slash(URL) },
        try
            {ok, LedgerMsg} = hb_ao:resolve(
                #{ <<"device">> => <<"node-process@1.0">> }, Name, Opts),
            RealLedger = hb_util:human_id(hb_message:id(LedgerMsg, signed, Opts)),
            Req = #{ <<"message-id">> => ID, <<"slot">> => <<"7">>,
                <<"sender">> => Alice, <<"quantity">> => <<"25">> },
            Result = ingest(#{}, Req, Opts),
            Again = ingest(#{}, Req, Opts),
            Record = load_import(payment_key(#{ <<"token">> => Token,
                <<"message-id">> => ID }), Opts),
            Balance = read_p4_ledger_balance_at(LedgerPath, Alice, Opts),
            NoticeTarget =
                case Record of
                    {ok, #{ <<"credit-notice">> := Notice }} ->
                        hb_maps:get(<<"target">>, Notice, undefined, Opts);
                    _ -> undefined
                end,
            Summary = {
                case Result of
                    {ok, #{ <<"status">> := S }} -> S;
                    {error, #{ <<"status">> := C }} -> C
                end,
                case Record of
                    {ok, #{ <<"status">> := RS }} -> RS;
                    Other -> Other
                end,
                Balance
            },
            io:format(standard_error,
                "~nledger mismatch: real-ledger=~s notice-target=~p~n"
                "ledger mismatch: ingest=~P~nledger mismatch: retry=~P~n"
                "ledger mismatch: {result, record, real-ledger balance}=~p~n",
                [RealLedger, NoticeTarget, Result, 12, Again, 12, Summary]),
            % Correct: the import lands on the ledger the device reads, or the
            % mismatched configuration is refused before anything is
            % scheduled or persisted.
            ?assert(lists:member(Summary, [
                {<<"imported">>, <<"imported">>, {ok, 25}},
                {500, not_found, {ok, 0}}
            ]))
        after hb_mock_server:stop(Mock) end
    end}.

verify_rejects_self_transfer_and_non_positive_quantity_before_fetch_test() ->
    Deposit = hb_util:encode(crypto:strong_rand_bytes(32)),
    Ledger = hb_util:encode(crypto:strong_rand_bytes(32)),
    Opts = #{
        <<"ao-payment-token">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"ao-payment-ledger">> => Ledger,
        <<"ao-payment-deposit-address">> => Deposit,
        <<"ao-payment-ledger-path">> => <<"/", Ledger/binary, "~process@1.0">>
    },
    Request = #{
        <<"message-id">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"slot">> => 1,
        <<"sender">> => Deposit,
        <<"quantity">> => 1
    },
    ?assertMatch(
        {error, #{ <<"status">> := 400 }},
        verify(#{}, Request, Opts)
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 400 }},
        verify(
            #{},
            Request#{
                <<"sender">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"quantity">> => 0
            },
            Opts
        )
    ).

charge_validation_requires_operator_and_single_account_test() ->
    Wallet = ar_wallet:new(),
    Operator = hb_util:human_id(ar_wallet:to_address(Wallet)),
    Payer = hb_util:encode(crypto:strong_rand_bytes(32)),
    Recipient = hb_util:encode(crypto:strong_rand_bytes(32)),
    Opts = #{
        priv_wallet => Wallet,
        <<"priv-wallet">> => Wallet,
        <<"operator">> => Operator,
        <<"p4-recipient">> => Recipient
    },
    Unsigned = #{
        <<"account">> => Payer,
        <<"recipient">> => Recipient,
        <<"quantity">> => 7
    },
    Signed = hb_message:commit(Unsigned, Opts),
    ?assertMatch(
        {error, #{ <<"status">> := 403 }},
        validate_charge_request(#{}, Unsigned, Opts)
    ),
    ?assertEqual(
        {ok, Payer, Recipient, 7},
        validate_charge_request(#{}, Signed, Opts)
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 400 }},
        validate_charge_request(
            #{},
            hb_message:commit(Unsigned#{<<"account">> => [Payer]}, Opts),
            Opts
        )
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 400 }},
        validate_charge_request(
            #{},
            hb_message:commit(maps:remove(<<"recipient">>, Unsigned), Opts),
            Opts
        )
    ),
    AttackerWallet = ar_wallet:new(),
    Attacker = hb_util:human_id(ar_wallet:to_address(AttackerWallet)),
    AttackerReq = hb_message:commit(
        Unsigned,
        #{ <<"priv-wallet">> => AttackerWallet }
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 403 }},
        validate_charge_request(#{ <<"operator">> => Attacker }, AttackerReq, Opts)
    ).

trusted_node_scope_ignores_base_overrides_test() ->
    Opts = #{
        <<"ao-payment-ledger-path">> => <<"/~node-process@1.0/trusted">>,
        <<"ao-payment-reservation-amount">> => 2100
    },
    Base = #{
        <<"ledger-path">> => <<"/~node-process@1.0/caller">>,
        <<"reservation-amount">> => 1
    },
    ?assertEqual(<<"/~node-process@1.0/trusted">>, ledger_path(Base, Opts)),
    ?assertEqual(2100, reservation_amount(Base, Opts)),
    ?assertEqual(undefined, ledger_path(Base, #{})),
    ?assertEqual(0, reservation_amount(Base, #{})).

verify_schedule_matches_expected_transfer_test() ->
    Schedule = #{
        <<"edges">> => [
            #{
                <<"node">> => #{
                    <<"message">> => #{
                        <<"Id">> => <<"message-id">>,
                        <<"Tags">> => [
                            tag(<<"Action">>, <<"Transfer">>),
                            tag(<<"Recipient">>, <<"node-address">>),
                            tag(<<"Quantity">>, <<"1">>)
                        ]
                    },
                    <<"assignment">> => #{
                        <<"Tags">> => [tag(<<"Nonce">>, <<"7">>)]
                    }
                }
            }
        ]
    },
    Expected = #{
        <<"message-id">> => <<"message-id">>,
        <<"ledger">> => <<"ledger">>,
        <<"deposit-address">> => <<"node-address">>,
        <<"quantity">> => <<"1">>,
        <<"slot">> => <<"7">>
    },
    ?assertEqual(ok, verify_schedule(Schedule, Expected, #{})),
    ?assertMatch(
        {error, #{ <<"status">> := 402 }},
        verify_schedule(
            Schedule,
            Expected#{ <<"quantity">> => <<"2">> },
            #{}
        )
    ).

ledger_route_prefers_configured_path_test() ->
    ?assertEqual(
        <<"/~node-process@1.0/ledger">>,
        ledger_route(
            #{
                <<"ledger">> => <<"ledger-id">>,
                <<"ledger-path">> => <<"/~node-process@1.0/ledger/">>
            },
            #{}
        )
    ).

ledger_route_falls_back_to_process_id_test() ->
    ?assertEqual(
        <<"/ledger-id~process@1.0">>,
        ledger_route(#{ <<"ledger">> => <<"ledger-id">> }, #{})
    ).

credit_to_payment_uses_sender_without_forwarded_recipient_test() ->
    Expected = payment_expected(undefined),
    Credit = credit_notice([]),
    ?assertMatch(
        {ok, #{ <<"recipient">> := <<"sender">> }},
        credit_to_payment(Credit, Expected, #{})
    ).

credit_to_payment_respects_forwarded_recipient_test() ->
    Recipient = hb_util:encode(crypto:strong_rand_bytes(32)),
    Expected = payment_expected(Recipient),
    Credit = credit_notice([tag(<<"X-HB-Recipient">>, Recipient)]),
    ?assertMatch(
        {ok, #{ <<"recipient">> := Recipient }},
        credit_to_payment(Credit, Expected, #{})
    ).

credit_to_payment_rejects_requested_recipient_mismatch_test() ->
    Expected = payment_expected(hb_util:encode(crypto:strong_rand_bytes(32))),
    Credit = credit_notice([
        tag(<<"X-HB-Recipient">>, hb_util:encode(crypto:strong_rand_bytes(32)))
    ]),
    ?assertMatch(
        {error, #{
            <<"status">> := 400,
            <<"body">> := <<"Requested recipient does not match AO Credit-Notice.">>
        }},
        credit_to_payment(Credit, Expected, #{})
    ).

%% A requested recipient in any committer form matches a Credit-Notice that
%% forwards the same address in any committer form.
credit_to_payment_matches_requested_recipient_in_did_ar_form_test() ->
    A = hb_util:encode(crypto:strong_rand_bytes(32)),
    lists:foreach(
        fun(Form) ->
            ?assertMatch(
                {ok, #{ <<"recipient">> := A }},
                credit_to_payment(
                    credit_notice([tag(<<"X-HB-Recipient">>, Form)]),
                    payment_expected(<<"did:ar:", A/binary>>),
                    #{}
                )
            )
        end,
        [A, <<"did:ar:", A/binary>>, hb_committer:uri(A)]
    ).

%% A forwarded X-HB-Recipient in a committer form (an address, a did:ar URI,
%% or the uri-did-ar label of hb_message:signers) is credited to the normalised
%% address that P4 reads. Any other value is refused, naming the tag, before
%% anything is stored or scheduled.
import_recipient_is_normalised_or_refused_test() ->
    A = hb_util:encode(crypto:strong_rand_bytes(32)),
    lists:foreach(
        fun(Form) ->
            ?assertEqual(A, normalize_target(Form)),
            ?assertMatch(
                {ok, #{ <<"recipient">> := A }},
                credit_to_payment(
                    credit_notice([tag(<<"X-HB-Recipient">>, Form)]),
                    payment_expected(undefined),
                    #{}
                )
            )
        end,
        [A, <<"did:ar:", A/binary>>, hb_committer:uri(A)]
    ),
    lists:foreach(
        fun(Bad) ->
            ?assertMatch(
                {error, #{
                    <<"status">> := 400,
                    <<"tag">> := <<"X-HB-Recipient">>
                }},
                credit_to_payment(
                    credit_notice([tag(<<"X-HB-Recipient">>, Bad)]),
                    payment_expected(undefined),
                    #{}
                )
            )
        end,
        [<<" ", A/binary>>, <<"local-recipient">>, <<>>,
            <<"local-recipient-0123456789abcdef">>]
    ).

%% The imported recipient is used inside the ledger read path, so a value that
%% carries path syntax is refused before it is used anywhere.
import_recipient_rejects_path_syntax_test() ->
    lists:foreach(
        fun(Bad) ->
            ?assertMatch(
                {error, #{
                    <<"status">> := 400,
                    <<"tag">> := <<"X-HB-Recipient">>
                }},
                credit_to_payment(
                    credit_notice([tag(<<"X-HB-Recipient">>, Bad)]),
                    payment_expected(undefined),
                    #{}
                )
            )
        end,
        [<<"a/b">>, <<"x/(/~meta@1.0/info/address)">>, <<"x~meta@1.0">>,
            <<"x&k=v">>]
    ).

%% End to end: a verified AO transfer whose Credit-Notice forwards
%% X-HB-Recipient=did:ar:<A> is imported and credited to A, the account P4
%% reads, instead of being stranded under the did:ar string.
import_did_ar_recipient_credits_p4_account_test_() ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(inets),
        Store = hb_test_utils:test_store(hb_store_volatile, <<"did-ar-recipient">>),
        hb_store:start(Store),
        Wallet = ar_wallet:new(),
        Node = hb_util:human_id(ar_wallet:to_address(Wallet)),
        [Token, Sender, A, ID] =
            [hb_util:encode(crypto:strong_rand_bytes(32)) || _ <- lists:seq(1, 4)],
        Q = <<"25">>,
        Result = #{ <<"raw">> => #{ <<"Messages">> => [
            #{ <<"Target">> => Sender, <<"Tags">> => [
                tag(<<"Action">>, <<"Debit-Notice">>),
                tag(<<"Recipient">>, Node), tag(<<"Quantity">>, Q)] },
            #{ <<"Target">> => Node, <<"Tags">> => [
                tag(<<"Action">>, <<"Credit-Notice">>),
                tag(<<"Sender">>, Sender), tag(<<"Quantity">>, Q),
                tag(<<"X-HB-Recipient">>, <<"did:ar:", A/binary>>)] }
        ]}},
        Schedule = #{ <<"edges">> => [#{ <<"node">> => #{
            <<"message">> => #{ <<"Id">> => ID, <<"Tags">> => [
                tag(<<"Action">>, <<"Transfer">>),
                tag(<<"Recipient">>, Node), tag(<<"Quantity">>, Q)] },
            <<"assignment">> => #{ <<"Tags">> => [tag(<<"Nonce">>, <<"7">>)] }
        }}]},
        {ok, MockURL, Mock} = hb_mock_server:start([{"/[...]", mainnet,
            fun(Req) ->
                case binary:match(maps:get(<<"path">>, Req, <<>>), <<"/schedule">>) of
                    nomatch -> {200, hb_json:encode(Result)};
                    _ -> {200, hb_json:encode(Schedule)}
                end
            end}]),
        Name = <<"did-ar-ledger-",
            (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
        LedgerPath = <<"/~node-process@1.0/", Name/binary>>,
        HBRoot = filename:dirname(filename:dirname(code:which(hb))),
        {ok, Script} =
            file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
        URL = hb_http_server:start_node(#{
            store => Store, <<"store">> => Store,
            priv_wallet => Wallet, <<"priv-wallet">> => Wallet,
            <<"operator">> => Node, <<"port">> => 0,
            <<"ao-payment-token">> => Token,
            <<"ao-payment-deposit-address">> => Node,
            <<"ao-payment-ledger-path">> => LedgerPath,
            <<"ao-payment-mainnet-url">> => MockURL,
            <<"ao-payment-settlement-timeout-ms">> => 3000,
            <<"ao-payment-settlement-poll-ms">> => 50,
            <<"node-processes">> => #{ Name => #{
                <<"device">> => <<"process@1.0">>,
                <<"execution-device">> => <<"lua@5.3a">>,
                <<"scheduler-device">> => <<"scheduler@1.0">>,
                <<"module">> => [#{ <<"content-type">> => <<"text/x-lua">>,
                    <<"name">> => <<"token.lua">>, <<"body">> => Script }],
                <<"balance">> => #{ <<"seed">> => 1 },
                <<"admin">> => Node,
                <<"token">> => Token
            }}
        }),
        Opts0 = (hb_http_server:get_opts())#{
            <<"ao-payment-node">> => strip_trailing_slash(URL) },
        try
            {ok, LedgerMsg} = hb_ao:resolve(
                #{ <<"device">> => <<"node-process@1.0">> }, Name, Opts0),
            Opts = Opts0#{ <<"ao-payment-ledger">> =>
                hb_util:human_id(hb_message:id(LedgerMsg, signed, Opts0)) },
            ?assertMatch(
                {ok, #{ <<"status">> := <<"imported">>, <<"recipient">> := A }},
                ingest(#{}, #{ <<"message-id">> => ID, <<"slot">> => <<"7">>,
                    <<"sender">> => Sender, <<"quantity">> => Q }, Opts)
            ),
            ?assertEqual({ok, 25}, read_p4_ledger_balance_at(LedgerPath, A, Opts))
        after hb_mock_server:stop(Mock) end
    end}.

read_ledger_balance_requires_recipient_test() ->
    ?assertMatch(
        {error, #{ <<"status">> := 400 }},
        read_ledger_balance(#{ <<"ledger">> => <<"missing">> }, #{})
    ).

normalize_balance_returns_error_for_non_integer_test() ->
    ?assertMatch(
        {error, #{ <<"status">> := 503 }},
        normalize_balance(<<"not-a-balance">>)
    ).

p4_balance_missing_ledger_path_test() ->
    ?assertMatch(
        {error, #{ <<"status">> := 500 }},
        balance(#{}, #{ <<"target">> => <<"alice">> }, #{})
    ).

p4_balance_missing_target_returns_zero_test() ->
    ?assertEqual(
        {ok, 0},
        balance(
            #{},
            #{},
            #{
                <<"ao-payment-ledger-path">> =>
                    <<"/~node-process@1.0/ledger">>
            }
        )
    ).

p4_charge_missing_ledger_path_test() ->
    ?assertMatch(
        {error, #{ <<"status">> := 500 }},
        charge(#{}, #{}, #{})
    ).

p4_balance_target_uses_nested_request_target_test() ->
    ?assertEqual(
        <<"alice">>,
        balance_target(
            #{ <<"request">> => #{ <<"target">> => <<"alice">> } },
            #{}
        )
    ).

settlement_config_defaults_and_overrides_test() ->
    ?assertEqual(?DEFAULT_SETTLEMENT_TIMEOUT_MS, settlement_timeout_ms(#{})),
    ?assertEqual(
        42,
        settlement_timeout_ms(#{ <<"ao-payment-settlement-timeout-ms">> => <<"42">> })
    ),
    ?assertEqual(?DEFAULT_SETTLEMENT_POLL_MS, settlement_poll_ms(#{})),
    ?assertEqual(
        25,
        settlement_poll_ms(#{ ao_payment_settlement_poll_ms => 25 })
    ).

withdraw_accepts_private_secret_test() ->
    Recipient = hb_util:encode(crypto:strong_rand_bytes(32)),
    NodeMsg =
        hb_private:set(
            #{ <<"p4-recipient">> => Recipient },
            <<"ao-payment-withdraw-secret">>,
            <<"secret">>,
            #{}
        ),
    Req = #{
        <<"recipient">> => Recipient,
        <<"quantity">> => <<"7">>,
        <<"withdraw-id">> => <<"secret-withdrawal">>,
        <<"withdraw-secret">> => <<"secret">>
    },
    ?assertMatch(
        {ok, #{ <<"quantity">> := 7, <<"withdraw-id">> := <<"secret-withdrawal">> }},
        validate_withdrawal(#{}, Req, NodeMsg)
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 400 }},
        validate_withdrawal(#{}, maps:remove(<<"withdraw-id">>, Req), NodeMsg)
    ).

withdraw_rejects_unsigned_request_test() ->
    Operator = hb_util:encode(crypto:strong_rand_bytes(32)),
    ?assertMatch(
        {error, #{ <<"status">> := 403 }},
        validate_withdrawal(
            #{},
            #{
                <<"recipient">> => Operator,
                <<"quantity">> => <<"7">>
            },
            #{ <<"operator">> => Operator }
        )
    ).

withdraw_accepts_operator_signed_request_test() ->
    Wallet = ar_wallet:new(),
    Operator = hb_util:human_id(ar_wallet:to_address(Wallet)),
    NodeMsg = #{
        priv_wallet => Wallet,
        <<"priv-wallet">> => Wallet,
        <<"operator">> => Operator,
        <<"p4-recipient">> => Operator
    },
    Req =
        hb_message:commit(
            #{
                <<"recipient">> => Operator,
                <<"quantity">> => <<"7">>,
                <<"withdraw-id">> => <<"signed-withdrawal">>
            },
            NodeMsg
        ),
    ?assertMatch(
        {ok, #{ <<"quantity">> := 7 }},
        validate_withdrawal(#{}, Req, NodeMsg)
    ).

withdraw_rejects_non_operator_signed_request_test() ->
    Wallet = ar_wallet:new(),
    Operator = hb_util:encode(crypto:strong_rand_bytes(32)),
    NodeMsg = #{
        priv_wallet => Wallet,
        <<"priv-wallet">> => Wallet,
        <<"operator">> => Operator
    },
    Req =
        hb_message:commit(
            #{
                <<"recipient">> => Operator,
                <<"quantity">> => <<"7">>,
                <<"withdraw-id">> => <<"signed-withdrawal">>
            },
            NodeMsg
        ),
    ?assertMatch(
        {error, #{ <<"status">> := 403 }},
        validate_withdrawal(#{}, Req, NodeMsg)
    ).

withdraw_rejects_beneficiary_signer_destination_and_token_override_test() ->
    OperatorWallet = ar_wallet:new(),
    BeneficiaryWallet = ar_wallet:new(),
    Operator = hb_util:human_id(ar_wallet:to_address(OperatorWallet)),
    Beneficiary = hb_util:human_id(ar_wallet:to_address(BeneficiaryWallet)),
    OtherRecipient = hb_util:encode(crypto:strong_rand_bytes(32)),
    Token = hb_util:encode(crypto:strong_rand_bytes(32)),
    NodeMsg = #{
        priv_wallet => OperatorWallet,
        <<"priv-wallet">> => OperatorWallet,
        <<"operator">> => Operator,
        <<"p4-recipient">> => Beneficiary,
        <<"ao-payment-deposit-address">> => Beneficiary,
        <<"ao-payment-token">> => Token
    },
    Request = #{
        <<"recipient">> => Beneficiary,
        <<"quantity">> => 7,
        <<"withdraw-id">> => <<"guarded-withdrawal">>
    },
    BeneficiarySigned = hb_message:commit(
        Request,
        #{ <<"priv-wallet">> => BeneficiaryWallet }
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 403 }},
        validate_withdrawal(#{}, BeneficiarySigned, NodeMsg)
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 403 }},
        validate_withdrawal(
            #{},
            hb_message:commit(
                Request#{ <<"recipient">> => OtherRecipient },
                #{ <<"priv-wallet">> => OperatorWallet }
            ),
            NodeMsg
        )
    ),
    ?assertMatch(
        {error, #{ <<"status">> := 400 }},
        validate_withdrawal(
            #{},
            hb_message:commit(
                Request#{
                    <<"token">> => hb_util:encode(crypto:strong_rand_bytes(32))
                },
                #{ <<"priv-wallet">> => OperatorWallet }
            ),
            NodeMsg
        )
    ),
    ?assertMatch(
        {ok, #{ <<"recipient">> := Beneficiary, <<"token">> := Token }},
        validate_withdrawal(
            #{},
            hb_message:commit(Request, #{ <<"priv-wallet">> => OperatorWallet }),
            NodeMsg
        )
    ).

withdraw_test_summary({ok, M}) when is_map(M) ->
    {ok, maps:with([<<"status">>, <<"withdraw-id">>, <<"message-id">>, <<"quantity">>], M)};
withdraw_test_summary({error, M}) when is_map(M) ->
    {error, maps:with([<<"status">>, <<"body">>], M)};
withdraw_test_summary(Other) -> Other.

%% A node whose operator is its own wallet, with a configured beneficiary and a
%% local MU mock that counts AO Transfer submissions.
withdraw_test_node() ->
    {ok, _} = application:ensure_all_started(hackney),
    Store = hb_test_utils:test_store(hb_store_volatile, <<"withdraw-authority">>),
    hb_store:start(Store),
    NodeWallet = ar_wallet:new(),
    Operator = hb_util:human_id(ar_wallet:to_address(NodeWallet)),
    Beneficiary = hb_util:encode(crypto:strong_rand_bytes(32)),
    {ok, MU, Mock} = hb_mock_server:start([
        {"/", mu, {202, <<"{\"message\":\"Processing DataItem\"}">>}}
    ]),
    Node = hb_http_server:start_node(#{
        store => Store, <<"store">> => Store,
        priv_wallet => NodeWallet, <<"priv-wallet">> => NodeWallet,
        <<"port">> => 0,
        <<"operator">> => Operator,
        <<"ao-payment-token">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"ao-payment-withdraw-recipient">> => Beneficiary,
        <<"ao-payment-submit-url">> => MU
    }),
    #{ node => Node, wallet => NodeWallet, beneficiary => Beneficiary, mock => Mock }.

%% One operator signature sends AO at most once over HTTP. A signature that
%% does not cover a withdraw-id cannot be given one by a query or path key,
%% and a signed withdraw-id cannot be replaced.
signed_withdrawal_sends_at_most_once_over_http_test_() ->
    {timeout, 60, fun() ->
        F = withdraw_test_node(),
        Mock = maps:get(mock, F),
        try
            Sign = fun(Msg) ->
                hb_message:commit(Msg, #{ <<"priv-wallet">> => maps:get(wallet, F) })
            end,
            Post = fun(Suffix, Msg) ->
                hb_http:post(maps:get(node, F),
                    <<"/~ao-payment@1.12/withdraw", Suffix/binary>>, Msg, #{})
            end,
            Beneficiary = maps:get(beneficiary, F),
            NoID = Sign(#{ <<"recipient">> => Beneficiary, <<"quantity">> => 7 }),
            Unbound = [Post(S, NoID)
                || S <- [<<>>, <<"?withdraw-id=replay-1">>, <<"&withdraw-id=replay-2">>]],
            WithID = Sign(#{ <<"recipient">> => Beneficiary, <<"quantity">> => 5,
                <<"withdraw-id">> => <<"op-1">> }),
            Bound = [Post(S, WithID)
                || S <- [<<>>, <<>>, <<"?withdraw-id=replay-3">>, <<"&withdraw-id=replay-4">>]],
            Sent = hb_mock_server:get_requests(Mock, mu),
            io:format(standard_error, "~nunbound=~p~nbound=~p~nmu-transfers=~p~n",
                [[withdraw_test_summary(R) || R <- Unbound],
                 [withdraw_test_summary(R) || R <- Bound], length(Sent)]),
            ?assertMatch({ok, #{ <<"status">> := <<"submitted">>,
                <<"withdraw-id">> := <<"op-1">>, <<"quantity">> := 5 }}, hd(Bound)),
            ?assertMatch({ok, #{ <<"status">> := <<"already-submitted">> }},
                lists:nth(2, Bound)),
            ?assertEqual(1, length(Sent))
        after hb_mock_server:stop(Mock) end
    end}.

%% validate_withdrawal/3 takes the withdrawal only from fields the operator's
%% commitment covers: a missing withdraw-id, or a withdraw-id or quantity
%% added beside the signature, is refused.
withdrawal_fields_must_be_operator_committed_test() ->
    Wallet = ar_wallet:new(),
    Operator = hb_util:human_id(ar_wallet:to_address(Wallet)),
    NodeMsg = #{ priv_wallet => Wallet, <<"priv-wallet">> => Wallet,
        <<"operator">> => Operator, <<"p4-recipient">> => Operator },
    WithID = hb_message:commit(#{ <<"recipient">> => Operator,
        <<"quantity">> => <<"7">>, <<"withdraw-id">> => <<"op-1">> }, NodeMsg),
    ?assertMatch({ok, #{ <<"withdraw-id">> := <<"op-1">>, <<"quantity">> := 7 }},
        validate_withdrawal(#{}, WithID, NodeMsg)),
    NoID = hb_message:commit(#{ <<"recipient">> => Operator,
        <<"quantity">> => <<"7">> }, NodeMsg),
    NoQuantity = hb_message:commit(#{ <<"recipient">> => Operator,
        <<"withdraw-id">> => <<"op-2">> }, NodeMsg),
    [?assertMatch({error, #{ <<"status">> := 400 }}, validate_withdrawal(#{}, Msg, NodeMsg))
     || Msg <- [
            NoID,
            NoID#{ <<"withdraw-id">> => <<"attacker-1">> },
            NoQuantity#{ <<"quantity">> => <<"1000">> }
        ]],
    ?assertMatch({error, _},
        validate_withdrawal(#{}, WithID#{ <<"withdraw-id">> => <<"attacker-2">> }, NodeMsg)).

%% The node signs every import Credit-Notice it schedules onto the ledger with
%% its own wallet, which is also the operator, and a depositor chooses its
%% `recipient' through X-HB-Recipient. Such a notice is not a withdrawal.
node_signed_credit_notice_is_not_withdraw_authority_test_() ->
    {timeout, 60, fun() ->
        F = withdraw_test_node(),
        Mock = maps:get(mock, F),
        try
            Opts = hb_http_server:get_opts(),
            Notice = prepare_credit_notice(#{
                <<"ledger">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"token">> => maps:get(<<"ao-payment-token">>, Opts),
                <<"sender">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"recipient">> => maps:get(beneficiary, F),
                <<"message-id">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"quantity">> => <<"1">>
            }, Opts),
            Results = [
                hb_http:post(maps:get(node, F),
                    <<"/~ao-payment@1.12/withdraw", Suffix/binary>>, Notice, #{})
             || Suffix <- [<<>>, <<"?withdraw-id=n1">>, <<"?withdraw-id=n2">>]
            ],
            Sent = hb_mock_server:get_requests(Mock, mu),
            io:format(standard_error, "~ncredit-notice-as-withdraw=~p~nmu-transfers=~p~n",
                [[withdraw_test_summary(R) || R <- Results], length(Sent)]),
            ?assertEqual([], Sent)
        after hb_mock_server:stop(Mock) end
    end}.

withdrawal_state_serializes_and_persists_single_submission_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-withdrawals">>),
    hb_store:start(Store),
    Wallet = ar_wallet:new(),
    Withdrawal = #{
        <<"token">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"quantity">> => 7,
        <<"withdraw-id">> => <<"single-submit">>,
        <<"submit-url">> => <<"https://mu.invalid">>
    },
    Opts = #{
        store => Store,
        <<"store">> => Store,
        priv_wallet => Wallet,
        <<"priv-wallet">> => Wallet
    },
    Key = withdrawal_key(Withdrawal),
    Counter = atomics:new(1, []),
    SubmitFun = fun(_Prepared, _NodeMsg) ->
        _ = atomics:add_get(Counter, 1, 1),
        timer:sleep(25),
        {ok, #{ <<"status">> => 202 }}
    end,
    Parent = self(),
    Ref = make_ref(),
    [
        spawn(fun() ->
            Result = with_withdrawal_lock(
                Key,
                fun() ->
                    submit_and_store_withdrawal(
                        Key,
                        Withdrawal,
                        Opts,
                        SubmitFun
                    )
                end
            ),
            Parent ! {Ref, Result}
        end)
     || _ <- lists:seq(1, 4)
    ],
    Results = [receive {Ref, Result} -> Result end || _ <- lists:seq(1, 4)],
    ?assertEqual(1, atomics:get(Counter, 1)),
    ?assertEqual(
        1,
        length([
            ok
         || {ok, #{ <<"status">> := <<"submitted">> }} <- Results
        ])
    ),
    ?assertEqual(
        3,
        length([
            ok
         || {ok, #{ <<"status">> := <<"already-submitted">> }} <- Results
        ])
    ),
    {ok, Persisted} = load_withdrawal(Key, Opts),
    ?assertEqual(<<"submitted">>, maps:get(<<"status">>, Persisted)),
    ?assertMatch(
        {error, #{ <<"status">> := 409 }},
        submit_and_store_withdrawal(
            Key,
            Withdrawal#{ <<"quantity">> => 8 },
            Opts,
            SubmitFun
        )
    ),
    ?assertEqual(1, atomics:get(Counter, 1)).

prepared_withdrawal_is_never_resubmitted_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-withdrawal-retry">>),
    hb_store:start(Store),
    Wallet = ar_wallet:new(),
    Withdrawal = #{
        <<"token">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"quantity">> => 7,
        <<"withdraw-id">> => <<"prepared-withdrawal">>,
        <<"submit-url">> => <<"https://mu.invalid">>
    },
    Opts = #{
        store => Store,
        <<"store">> => Store,
        priv_wallet => Wallet,
        <<"priv-wallet">> => Wallet
    },
    Key = withdrawal_key(Withdrawal),
    Prepared = prepare_withdrawal(Withdrawal, Opts),
    ok = store_withdrawal(Key, Prepared, Opts),
    Counter = atomics:new(1, []),
    SubmitFun = fun(_PreparedAgain, _NodeMsg) ->
        _ = atomics:add_get(Counter, 1, 1),
        {ok, #{ <<"status">> => 202 }}
    end,
    ?assertMatch(
        {error, #{ <<"status">> := 503 }},
        submit_and_store_withdrawal(Key, Withdrawal, Opts, SubmitFun)
    ),
    ?assertEqual(0, atomics:get(Counter, 1)).

unsent_withdrawal_is_submitted_once_on_retry_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-withdrawal-unsent">>),
    hb_store:start(Store),
    Wallet = ar_wallet:new(),
    Opts = #{ store => Store, <<"store">> => Store,
        priv_wallet => Wallet, <<"priv-wallet">> => Wallet },
    Parent = self(),
    Submit = fun(Outcome) ->
        fun(Prepared, _) -> Parent ! {submitted, Prepared}, Outcome() end
    end,
    Submitted = fun Drain(Acc) ->
        receive {submitted, P} -> Drain([P | Acc]) after 0 -> lists:reverse(Acc) end
    end,
    Refused = Submit(fun() -> {error, {failed_connect, [{to_address, {"127.0.0.1", 1}},
        {inet, [inet], econnrefused}]}} end),
    Accepted = Submit(fun() -> timer:sleep(25), {ok, #{ <<"status">> => 202 }} end),
    Base = #{
        <<"token">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"quantity">> => 7,
        <<"submit-url">> => <<"http://127.0.0.1:1">>
    },
    %% Refused: the record is unsent. Concurrent matching retries after the MU
    %% recovers submit the same signed item exactly once, to the current MU.
    Down = Base#{ <<"withdraw-id">> => <<"refused">> },
    Key = withdrawal_key(Down),
    ?assertMatch({error, #{ <<"status">> := 503 }},
        submit_and_store_withdrawal(Key, Down, Opts, Refused)),
    {ok, #{ <<"status">> := <<"unsent">> } = Unsent} = load_withdrawal(Key, Opts),
    [_] = Submitted([]),
    Up = Down#{ <<"submit-url">> => <<"http://mu.test">> },
    Ref = make_ref(),
    [spawn(fun() -> Parent ! {Ref, with_withdrawal_lock(Key, fun() ->
            submit_and_store_withdrawal(Key, Up, Opts, Accepted) end)} end)
        || _ <- lists:seq(1, 4)],
    Results = [receive {Ref, R} -> R after 10000 -> error(timeout) end
        || _ <- lists:seq(1, 4)],
    ?assertEqual(1, length([ok || {ok, #{ <<"status">> := <<"submitted">> }} <- Results])),
    ?assertEqual(3, length([ok || {ok, #{ <<"status">> := <<"already-submitted">> }} <- Results])),
    [Resent] = Submitted([]),
    ?assertEqual(maps:get(<<"signed-item">>, Unsent), maps:get(<<"signed-item">>, Resent)),
    ?assertEqual(<<"http://mu.test">>, maps:get(<<"submit-url">>, Resent)),
    {ok, #{ <<"status">> := <<"submitted">>, <<"message-id">> := MessageID }} =
        load_withdrawal(Key, Opts),
    ?assertEqual(maps:get(<<"message-id">>, Unsent), MessageID),
    %% A crash during the retry leaves it prepared, which is never resubmitted.
    Crash = Base#{ <<"withdraw-id">> => <<"crashed-retry">> },
    CrashKey = withdrawal_key(Crash),
    {error, _} = submit_and_store_withdrawal(CrashKey, Crash, Opts, Refused),
    ?assertExit(crash_after_acceptance, submit_and_store_withdrawal(CrashKey, Crash, Opts,
        Submit(fun() -> exit(crash_after_acceptance) end))),
    {ok, #{ <<"status">> := <<"prepared">> }} = load_withdrawal(CrashKey, Opts),
    ?assertMatch({error, #{ <<"status">> := 503 }},
        submit_and_store_withdrawal(CrashKey, Crash, Opts, Accepted)),
    ?assertEqual(2, length(Submitted([]))),
    %% Any other failure may follow delivery: uncertain, and never resent.
    [begin
        Failed = Base#{ <<"withdraw-id">> => WithdrawID },
        FailedKey = withdrawal_key(Failed),
        {error, _} = submit_and_store_withdrawal(FailedKey, Failed, Opts,
            Submit(fun() -> Failure end)),
        {ok, #{ <<"status">> := <<"uncertain">> }} = load_withdrawal(FailedKey, Opts),
        ?assertMatch({error, #{ <<"status">> := 503 }},
            submit_and_store_withdrawal(FailedKey, Failed, Opts, Accepted)),
        ?assertEqual(1, length(Submitted([])))
    end || {WithdrawID, Failure} <- [
        {<<"timeout">>, {error, timeout}},
        {<<"closed">>, {error, socket_closed_remotely}},
        {<<"rejected">>, {error, #{ <<"status">> => 500, <<"body">> => <<>> }}}
    ]].

withdraw_posts_legacy_mu_test_() ->
    {timeout, 30, fun() ->
        {ok, _} = application:ensure_all_started(hackney),
        ok = hb_http:start(),
        ok = hb_http_client:init_prometheus(),
        Token = hb_util:encode(crypto:strong_rand_bytes(32)),
        Recipient = hb_util:encode(crypto:strong_rand_bytes(32)),
        Store = hb_test_utils:test_store(),
        Wallet = ar_wallet:new(),
        Opts0 = #{
            store => Store,
            <<"store">> => Store,
            priv_wallet => Wallet,
            <<"priv-wallet">> => Wallet
        },
        {ok, SubmitURL, MockHandle} =
            hb_mock_server:start([
                {
                    "/",
                    submit,
                    {202, <<"{\"message\":\"Processing DataItem\"}">>}
                }
            ]),
        NodeMsg = Opts0,
        try
            Prepared = prepare_withdrawal(
                #{
                    <<"token">> => Token,
                    <<"recipient">> => Recipient,
                    <<"quantity">> => 7,
                    <<"withdraw-id">> => <<"test-withdrawal">>,
                    <<"submit-url">> => SubmitURL
                },
                NodeMsg
            ),
            {ok, SubmitResult} = submit_prepared_withdrawal(Prepared, NodeMsg),
            Result = withdrawal_response(
                Prepared#{
                    <<"status">> => <<"submitted">>,
                    <<"submit-response">> => SubmitResult
                }
            ),
            [Captured] = hb_mock_server:get_requests(submit, 1, MockHandle),
            Headers = hb_maps:get(<<"headers">>, Captured, #{}, #{}),
            ?assertEqual(
                <<"application/octet-stream">>,
                hb_maps:get(<<"content-type">>, Headers, undefined, #{})
            ),
            RawTX =
                ar_bundles:deserialize(
                    hb_maps:get(<<"body">>, Captured, undefined, #{})
                ),
            ?assert(ar_bundles:verify_item(RawTX)),
            ?assertEqual(hb_util:decode(Token), RawTX#tx.target),
            ?assertEqual(<<"1984">>, RawTX#tx.data),
            RawTags = RawTX#tx.tags,
            ?assert(lists:member({<<"Data-Protocol">>, <<"ao">>}, RawTags)),
            ?assert(lists:member({<<"Variant">>, <<"ao.TN.1">>}, RawTags)),
            ?assert(lists:member({<<"Type">>, <<"Message">>}, RawTags)),
            ?assert(lists:member({<<"Action">>, <<"Transfer">>}, RawTags)),
            ?assert(lists:member({<<"Recipient">>, Recipient}, RawTags)),
            ?assert(lists:member({<<"Quantity">>, <<"7">>}, RawTags)),
            ?assertEqual(
                hb_util:human_id(RawTX#tx.id),
                hb_maps:get(<<"message-id">>, Result, undefined, NodeMsg)
            )
        after
            hb_mock_server:stop(MockHandle)
        end
    end}.

%% A connect failure proves the item never left the node only if it was the
%% sole attempt. An MU that reads a whole POST on a kept-alive connection and
%% then dies must not be reported as a connect failure.
mu_post_connect_failure_only_before_delivery_test_() ->
    {timeout, 60, fun() ->
        Item = ar_bundles:sign_item(#tx{ data = <<"1984">> }, ar_wallet:new()),
        ?assertMatch({error, {failed_connect, _}},
            post_legacy_mu(<<"http://127.0.0.1:1">>, Item)),
        ?assertMatch({error, {failed_connect, _}},
            post_legacy_mu(<<"http://mu.invalid">>, Item)),
        {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
        {ok, Port} = inet:port(Listen),
        Parent = self(),
        Size = byte_size(ar_bundles:serialize(Item)),
        MU = spawn(fun() -> mu_reads_second_post_then_dies(Listen, Size, Parent) end),
        ok = gen_tcp:controlling_process(Listen, MU),
        URL = <<"http://127.0.0.1:", (integer_to_binary(Port))/binary>>,
        ?assertMatch({ok, #{ <<"status">> := 202 }}, post_legacy_mu(URL, Item)),
        Second = post_legacy_mu(URL, Item),
        receive {MU, delivered} -> ok after 5000 -> error(second_post_not_delivered) end,
        ?assertMatch({error, _}, Second),
        ?assertNotMatch({error, {failed_connect, _}}, Second),
        %% Nor is a redirect or Retry-After to an MU that is gone by then.
        [begin
            {OnceURL, Once} = mu_answers_once(Size, Response),
            Answered = post_legacy_mu(OnceURL, Item),
            receive {Once, delivered} -> ok after 5000 -> error(post_not_delivered) end,
            ?assertMatch({error, #{ <<"status">> := Status }}, Answered)
        end || {Status, Response} <- [
            {307, <<"HTTP/1.1 307 Temporary Redirect\r\nlocation: http://127.0.0.1:1/\r\n"
                "content-length: 0\r\n\r\n">>},
            {503, <<"HTTP/1.1 503 Service Unavailable\r\nretry-after: 0\r\n"
                "content-length: 0\r\n\r\n">>}
        ]]
    end}.

mu_answers_once(Size, Response) ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
    {ok, Port} = inet:port(Listen),
    Parent = self(),
    MU = spawn(fun() ->
        {ok, Socket} = gen_tcp:accept(Listen),
        ok = recv_mu_post(Socket, Size, <<>>),
        gen_tcp:close(Listen),
        Parent ! {self(), delivered},
        ok = gen_tcp:send(Socket, Response),
        gen_tcp:close(Socket)
    end),
    ok = gen_tcp:controlling_process(Listen, MU),
    {<<"http://127.0.0.1:", (integer_to_binary(Port))/binary>>, MU}.

mu_reads_second_post_then_dies(Listen, Size, Parent) ->
    {ok, First} = gen_tcp:accept(Listen),
    ok = recv_mu_post(First, Size, <<>>),
    ok = gen_tcp:send(First, <<"HTTP/1.1 202 Accepted\r\ncontent-length: 0\r\n\r\n">>),
    Self = self(),
    spawn(fun() ->
        case gen_tcp:accept(Listen) of
            {ok, New} -> ok = gen_tcp:controlling_process(New, Self), Self ! {accepted, New};
            _ -> ok
        end
    end),
    {Second, Data} = next_mu_post(First),
    ok = recv_mu_post(Second, Size, Data),
    gen_tcp:close(Listen),
    Parent ! {self(), delivered},
    gen_tcp:close(Second),
    gen_tcp:close(First).

%% The second POST arrives on the kept-alive connection or on a new one.
next_mu_post(First) ->
    receive {accepted, New} -> {New, <<>>}
    after 0 ->
        case gen_tcp:recv(First, 0, 50) of
            {ok, Data} -> {First, Data};
            {error, timeout} -> next_mu_post(First);
            {error, closed} ->
                receive {accepted, New} -> {New, <<>>} after 5000 -> error(no_second_post) end
        end
    end.

recv_mu_post(Socket, Size, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [_Head, Body] when byte_size(Body) >= Size -> ok;
        _ ->
            {ok, Data} = gen_tcp:recv(Socket, 0, 5000),
            recv_mu_post(Socket, Size, <<Acc/binary, Data/binary>>)
    end.

reservation_request_requires_p4_admission_target_test() ->
    Wallet = ar_wallet:new(),
    Account = hb_util:human_id(ar_wallet:to_address(Wallet)),
    Request = hb_message:commit(
        #{ <<"path">> => <<"/paid">> },
        #{ <<"priv-wallet">> => Wallet }
    ),
    ?assertEqual(
        none,
        reservation_request(Account, #{ <<"request">> => Request }, #{})
    ),
    ?assertMatch(
        {ok, _},
        reservation_request(
            Account,
            #{ <<"target">> => Account, <<"request">> => Request },
            #{}
        )
    ),
    ?assertEqual(
        invalid,
        reservation_request(
            Account,
            #{
                <<"target">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"request">> => Request
            },
            #{}
        )
    ).

reservation_is_numeric_and_bounded_by_available_credit_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"numeric-reservation">>),
    hb_store:start(Store),
    Opts = #{store => Store, <<"store">> => Store,
        <<"ao-payment-reservation-amount">> => 100},
    ?assertEqual({ok, 7}, reserve_request(#{}, <<"payer">>, <<"request">>,
        7, #{}, false, Opts)),
    {ok, State} = load_reservations(<<"payer">>, Opts),
    ?assertEqual(7, reserved_total(State)),
    ?assertEqual({ok, 100}, reserve_request(#{}, <<"other">>, <<"request">>,
        1000, #{}, false, Opts)),
    ?assertEqual({ok, 0}, reserve_request(#{}, <<"empty">>, <<"request">>,
        0, #{}, false, Opts)).

reservation_serializes_concurrent_admission_and_persists_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-reservations">>),
    hb_store:start(Store),
    Wallet = ar_wallet:new(),
    Account = hb_util:human_id(ar_wallet:to_address(Wallet)),
    LedgerPath = <<"/~node-process@1.0/reservation-ledger">>,
    Opts = #{
        store => Store,
        <<"store">> => Store,
        <<"ao-payment-ledger-path">> => LedgerPath,
        <<"ao-payment-reservation-amount">> => 2100
    },
    Requests = [
        hb_message:commit(
            #{ <<"path">> => <<"/paid">>, <<"nonce">> => N },
            #{ <<"priv-wallet">> => Wallet }
        )
     || N <- lists:seq(1, 4)
    ],
    Parent = self(),
    Ref = make_ref(),
    Workers = [
        spawn(fun() ->
            Result = with_account_lock(
                LedgerPath,
                Account,
                fun() ->
                    reserve_balance(
                        #{},
                        Account,
                        2100,
                        #{ <<"target">> => Account, <<"request">> => Request },
                        Opts
                    )
                end
            ),
            Parent ! {Ref, Result},
            %% Stay in flight, as an admitted request does until its charge.
            receive {Ref, done} -> ok end
        end)
     || Request <- Requests
    ],
    Results = [receive {Ref, Result} -> Result end || _ <- Requests],
    ?assertEqual(1, length([ok || {ok, 2100} <- Results])),
    ?assertEqual(3, length([ok || {ok, 0} <- Results])),
    RestartOpts = maps:without([ao_payment_imports, <<"ao-payment-imports">>], Opts),
    {ok, Persisted} = load_reservations(Account, RestartOpts),
    ?assertEqual(2100, reserved_total(Persisted)),
    [Worker ! {Ref, done} || Worker <- Workers].

charging_record_persists_exact_signed_charge_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-charging">>),
    hb_store:start(Store),
    OperatorWallet = ar_wallet:new(),
    Account = hb_util:encode(crypto:strong_rand_bytes(32)),
    Recipient = hb_util:encode(crypto:strong_rand_bytes(32)),
    Key = hb_util:encode(crypto:strong_rand_bytes(32)),
    Opts = #{
        store => Store,
        <<"store">> => Store,
        priv_wallet => OperatorWallet,
        <<"priv-wallet">> => OperatorWallet
    },
    Req = #{
        <<"account">> => Account,
        <<"recipient">> => Recipient,
        <<"quantity">> => 7
    },
    {ok, LedgerCharge} = ledger_charge_request(Req, with_test_ledger(Opts)),
    State = #{
        Key => #{
            <<"status">> => <<"reserved">>,
            <<"amount">> => 10,
            <<"expires-at">> => erlang:system_time(millisecond) + 60000
        }
    },
    {ok, _} = mark_reservation_charging(
        Account,
        Recipient,
        7,
        Key,
        LedgerCharge,
        20,
        3,
        State,
        Opts
    ),
    {ok, Persisted} = load_reservations(Account, Opts),
    Entry = maps:get(Key, Persisted),
    PersistedCharge = maps:get(<<"ledger-charge">>, Entry),
    ?assertEqual(20, maps:get(<<"payer-balance-before">>, Entry)),
    ?assertEqual(3, maps:get(<<"recipient-balance-before">>, Entry)),
    ?assertEqual(
        hb_message:id(LedgerCharge, all, Opts),
        hb_message:id(PersistedCharge, all, Opts)
    ),
    ?assert(prepared_charge_matches(Entry, Req, Account, 7, Opts)),
    ?assertNot(prepared_charge_matches(Entry, Req#{ <<"quantity">> => 8 }, Account, 8, Opts)),
    ?assertNot(
        prepared_charge_matches(
            Entry,
            Req#{ <<"recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)) },
            Account,
            7,
            Opts
        )
    ).

charge_reconciliation_never_assumes_an_unchanged_or_self_balance_test() ->
    %% Balances alone are never evidence: a self charge leaves no balance
    %% change to prove, and a charge without its exact signed ledger message
    %% has nothing to find in the ledger's schedule.
    Ledger = <<"/~node-process@1.0/no-ledger">>,
    Reservation = #{
        <<"payer-balance-before">> => 20,
        <<"recipient-balance-before">> => 3
    },
    ?assertEqual({error, missing_ledger_charge}, charge_was_applied(
        Ledger, <<"payer">>, <<"recipient">>, 7, Reservation, #{}
    )),
    ?assertEqual({error, self_charge_cannot_be_proven}, charge_was_applied(
        Ledger, <<"same">>, <<"same">>, 7,
        Reservation#{ <<"ledger-charge">> => #{ <<"quantity">> => 7 } }, #{}
    )).

same_request_cannot_reuse_active_reservation_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-replay">>),
    hb_store:start(Store),
    ClientWallet = ar_wallet:new(),
    Account = hb_util:human_id(ar_wallet:to_address(ClientWallet)),
    LedgerPath = <<"/~node-process@1.0/replay-ledger">>,
    Opts = #{
        store => Store,
        <<"store">> => Store,
        <<"ao-payment-ledger-path">> => LedgerPath,
        <<"ao-payment-reservation-amount">> => 2100
    },
    Request = hb_message:commit(
        #{ <<"path">> => <<"/paid">> },
        #{ <<"priv-wallet">> => ClientWallet }
    ),
    ?assertEqual(
        {ok, 2100},
        with_account_lock(
            LedgerPath,
            Account,
            fun() ->
                reserve_balance(
                    #{},
                    Account,
                    2100,
                    #{ <<"target">> => Account, <<"request">> => Request },
                    Opts
                )
            end
        )
    ),
    ?assertEqual(
        {ok, 0},
        reserve_balance(
            #{},
            Account,
            2100,
            #{ <<"target">> => Account, <<"request">> => Request },
            Opts
        )
    ).

%% A node with a real hyper-token Lua ledger, the payer funded with `Balance',
%% this device as the P4 ledger and `Extra' merged over the node message.
p4_ledger_node(Balance, Cap, Extra) ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"p4-ledger-node">>),
    hb_store:start(Store),
    HostWallet = ar_wallet:new(),
    Host = hb_util:human_id(ar_wallet:to_address(HostWallet)),
    PayerWallet = ar_wallet:new(),
    Payer = hb_util:human_id(ar_wallet:to_address(PayerWallet)),
    Name = <<"p4-ledger-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    Ledger = <<"/~node-process@1.0/", Name/binary>>,
    HBRoot = filename:dirname(filename:dirname(code:which(hb))),
    {ok, TokenScript} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
    {ok, P4Script} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token-p4.lua"])),
    Base = #{
        store => Store, <<"store">> => Store,
        priv_wallet => HostWallet, <<"priv-wallet">> => HostWallet,
        <<"port">> => 0,
        <<"operator">> => Host, <<"p4-recipient">> => Host,
        <<"ao-payment-token">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"ao-payment-deposit-address">> => Host,
        <<"ao-payment-ledger-path">> => Ledger,
        <<"ao-payment-reservation-amount">> => Cap,
        <<"ao-payment-auto-withdraw">> => false,
        <<"p4-non-chargable-routes">> => [
            #{ <<"template">> => <<"/~node-process@1.0/*">> },
            #{ <<"template">> => <<"/~p4@1.0/balance">> }
        ],
        <<"node-processes">> => #{ Name => #{
            <<"device">> => <<"process@1.0">>,
            <<"execution-device">> => <<"lua@5.3a">>,
            <<"scheduler-device">> => <<"scheduler@1.0">>,
            <<"module">> => [
                #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"token.lua">>,
                    <<"body">> => TokenScript },
                #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"p4.lua">>,
                    <<"body">> => P4Script }
            ],
            <<"balance">> => #{ Payer => Balance },
            <<"admin">> => Host
        }}
    },
    Node = hb_http_server:start_node(maps:merge(Base, Extra)),
    #{ node => Node, opts => hb_http_server:get_opts(), ledger => Ledger,
        host => Host, payer => Payer, payer_wallet => PayerWallet }.

p4_ledger_processor(PricingDevice) ->
    #{
        <<"device">> => <<"p4@1.0">>,
        <<"ledger-device">> => <<"ao-payment@1.12">>,
        <<"pricing-device">> => PricingDevice
    }.

%% The hold bounds admission against p4's estimate, not the measured price.
%% An upload whose metered price exceeds the hold is bundled by the time p4
%% charges it, so it is charged that price whenever the payer can cover it.
measured_price_above_hold_is_charged_after_bundling_test_() ->
    {timeout, 120, fun() ->
        {ServerHandle, GatewayOpts} =
            hb_mock_server:start_arweave_gateway(#{
                price => {200, <<"12345">>},
                tx_anchor => {200, hb_util:encode(rand:bytes(32))}
            }),
        try
            Rate = 2,
            Item = hb_message:commit(
                #{ <<"data">> => <<"metered-bundler-item">>, <<"test">> => <<"over-hold">> },
                #{ <<"priv-wallet">> => ar_wallet:new() },
                <<"ans104@1.0">>
            ),
            ItemSize = byte_size(ar_bundles:serialize(hb_message:convert(
                Item,
                #{ <<"device">> => <<"ans104@1.0">>, <<"bundle">> => true },
                <<"structured@1.0">>,
                #{}
            ))),
            Price = ItemSize * Rate,
            Cap = 100,
            ?assert(Price > Cap),
            Funds = Price + 50,
            Processor = p4_ledger_processor(<<"metering@1.0">>),
            Extra = GatewayOpts#{
                <<"bundler-max-items">> => 1,
                <<"metering-rates">> => #{
                    <<"arweave-bytes">> => Rate,
                    <<"beam-reductions">> => 0
                },
                <<"on">> => #{ <<"request">> => Processor, <<"response">> => Processor }
            },
            #{ node := Node, opts := Opts, ledger := Ledger, host := Host,
                payer := Payer, payer_wallet := PayerWallet } =
                    p4_ledger_node(Funds, Cap, Extra),
            Upload = hb_message:commit(
                #{
                    <<"path">> => <<"/~bundler@1.0/tx">>,
                    <<"bundler-subject">> => <<"body">>,
                    <<"body">> => Item
                },
                #{ <<"priv-wallet">> => PayerWallet }
            ),
            ?assertMatch({ok, _}, hb_http:post(Node, Upload, #{})),
            ?assertMatch([_], hb_mock_server:get_requests(tx, 1, ServerHandle, 5000)),
            ?assertEqual({ok, Funds - Price}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            ?assertEqual({ok, Price}, read_p4_ledger_balance_at(Ledger, Host, Opts))
        after
            hb_mock_server:stop(ServerHandle)
        end
    end}.

%% The part of a measured price above its own hold comes only from credit no
%% other live hold guarantees. When that credit cannot cover it, the executed
%% request is refused with a visible 402 and nothing is debited.
measured_price_above_hold_never_spends_another_hold_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := PayerWallet } = p4_ledger_node(100, 10, #{}),
        [First, Second] = [
            hb_message:commit(
                #{ <<"path">> => <<"/paid">>, <<"nonce">> => N },
                #{ <<"priv-wallet">> => PayerWallet }
            )
         || N <- [1, 2]
        ],
        Hold = fun(Request) ->
            balance(#{}, #{ <<"target">> => Payer, <<"request">> => Request }, Opts)
        end,
        Charge = fun(Request, Quantity) ->
            charge(#{}, hb_message:commit(
                #{ <<"account">> => Payer, <<"recipient">> => Host,
                    <<"quantity">> => Quantity, <<"request">> => Request },
                Opts
            ), Opts)
        end,
        ?assertEqual({ok, 10}, Hold(First)),
        ?assertEqual({ok, 10}, Hold(Second)),
        ?assertMatch(
            {error, #{ <<"status">> := 402, <<"price">> := 91, <<"required">> := 101 }},
            Charge(First, 91)
        ),
        ?assertEqual({ok, 100}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertMatch({ok, _}, Charge(First, 90)),
        ?assertEqual({ok, 10}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertMatch({ok, _}, Charge(Second, 10)),
        ?assertEqual({ok, 0}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual({ok, 100}, read_p4_ledger_balance_at(Ledger, Host, Opts))
    end}.

%% A `charging' reservation left durable by a crash between admission and the
%% ledger debit owes its measured quantity, not its smaller admission hold, on
%% reconciliation. `charging' entries are never pruned, so the stranded entry
%% persists. A later over-hold charge of a different request must leave that
%% full quantity intact: `reserved_total' counts the larger of a charging
%% entry's hold and its quantity. Without that, the second charge spends the
%% credit the in-flight charge still owes and drives the payer negative.
stale_charging_quantity_bounds_a_later_over_hold_charge_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := PayerWallet } = p4_ledger_node(100, 10, #{}),
        [First, Second] = [
            hb_message:commit(
                #{ <<"path">> => <<"/paid">>, <<"nonce">> => N },
                #{ <<"priv-wallet">> => PayerWallet }
            )
         || N <- [1, 2]
        ],
        Hold = fun(Request) ->
            balance(#{}, #{ <<"target">> => Payer, <<"request">> => Request }, Opts)
        end,
        Charge = fun(Request, Quantity) ->
            charge(#{}, hb_message:commit(
                #{ <<"account">> => Payer, <<"recipient">> => Host,
                    <<"quantity">> => Quantity, <<"request">> => Request },
                Opts
            ), Opts)
        end,
        % Admit both requests at the hold of 10.
        ?assertEqual({ok, 10}, Hold(First)),
        ?assertEqual({ok, 10}, Hold(Second)),
        % Second's charge was measured at 91, above its hold, and crashed after
        % the entry was marked `charging' but before the debit, leaving it
        % durable. Reconciliation of Second will still debit the full 91.
        KeySecond = request_key(Second, Opts),
        {ok, State0} = load_reservations(Payer, Opts),
        Stuck = (maps:get(KeySecond, State0))#{
            <<"status">> => <<"charging">>,
            <<"quantity">> => 91
        },
        ?assertEqual(ok, store_reservations(Payer, State0#{ KeySecond => Stuck }, Opts)),
        % First's measured price (15) exceeds its hold (10). The excess may come
        % only from credit no live hold guarantees. Second's in-flight charge
        % still owes 91, so the required credit is 15 + 91 = 106, above the
        % payer's 100. The charge is refused and nothing is debited.
        ?assertMatch(
            {error, #{ <<"status">> := 402, <<"price">> := 15, <<"required">> := 106 }},
            Charge(First, 15)
        ),
        ?assertEqual({ok, 100}, read_p4_ledger_balance_at(Ledger, Payer, Opts))
    end}.

%% A request p4 refuses (quote above its hold) never runs, so it must not keep
%% a hold: the payer's next, affordable request is admitted and charged.
rejected_admission_releases_its_hold_test_() ->
    {timeout, 90, fun() ->
        Processor = p4_ledger_processor(<<"simple-pay@1.0">>),
        Extra = #{
            <<"on">> => #{ <<"request">> => Processor, <<"response">> => Processor },
            <<"router-opts">> => #{ <<"offered">> => [
                #{ <<"template">> => <<"//big">>, <<"price">> => 60 },
                #{ <<"template">> => <<"//small">>, <<"price">> => 10 }
            ]}
        },
        #{ node := Node, opts := Opts, ledger := Ledger, host := Host,
            payer := Payer, payer_wallet := PayerWallet } = p4_ledger_node(50, 100, Extra),
        Big = hb_message:commit(
            #{ <<"path">> => <<"//big">>, <<"big">> => <<"big">> },
            #{ <<"priv-wallet">> => PayerWallet }
        ),
        {error, Denied} = hb_http:get(Node, Big, #{}),
        ?assertEqual(402, hb_maps:get(<<"status">>, Denied, undefined, #{})),
        ?assertEqual({ok, 50}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        %% Wait until the refused request's handler has exited.
        hb_util:wait_until(
            fun() ->
                {ok, Holds} = load_reservations(Payer, Opts),
                lists:all(
                    fun(#{ <<"owner">> := Owner }) ->
                            not is_process_alive(list_to_pid(binary_to_list(Owner)));
                       (_) ->
                            true
                    end,
                    maps:values(Holds)
                )
            end,
            5000
        ),
        Small = hb_message:commit(
            #{ <<"path">> => <<"//small">>, <<"small">> => <<"small-ok">> },
            #{ <<"priv-wallet">> => PayerWallet }
        ),
        ?assertEqual({ok, <<"small-ok">>}, hb_http:get(Node, Small, #{})),
        ?assertEqual({ok, 40}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual({ok, 10}, read_p4_ledger_balance_at(Ledger, Host, Opts))
    end}.

%% Admission and its response charge run in one request process, so a hold
%% whose process has exited can no longer be charged and is released at the
%% next admission. A hold whose request is still running is never released.
finished_request_hold_is_released_and_live_hold_kept_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-finished-hold">>),
    hb_store:start(Store),
    Wallet = ar_wallet:new(),
    Account = hb_util:human_id(ar_wallet:to_address(Wallet)),
    Opts = #{
        store => Store,
        <<"store">> => Store,
        <<"ao-payment-ledger-path">> => <<"/~node-process@1.0/finished-hold-ledger">>,
        <<"ao-payment-reservation-amount">> => 30
    },
    [Live, Refused, Next] = [
        hb_message:commit(
            #{ <<"path">> => <<"/paid">>, <<"nonce">> => N },
            #{ <<"priv-wallet">> => Wallet }
        )
     || N <- [1, 2, 3]
    ],
    Reserve = fun(Request) ->
        reserve_balance(
            #{}, Account, 50,
            #{ <<"target">> => Account, <<"request">> => Request },
            Opts
        )
    end,
    %% This test process stands for a request that is still running.
    ?assertEqual({ok, 30}, Reserve(Live)),
    %% A refused request: its process reserved the remaining credit and ended.
    {Pid, Ref} = spawn_monitor(fun() -> exit(Reserve(Refused)) end),
    receive {'DOWN', Ref, process, Pid, Refusal} -> ?assertEqual({ok, 20}, Refusal) end,
    ?assertEqual({ok, 20}, Reserve(Next)),
    {ok, State} = load_reservations(Account, Opts),
    ?assertEqual(
        lists:sort([request_key(Live, Opts), request_key(Next, Opts)]),
        lists:sort(maps:keys(State))
    ).

%% After a restart the request processes that owned the live holds are gone.
%% A persisted owner pid string may, by pid reuse, name an unrelated process
%% that is now alive. `hold_owner_alive' then reads the owner as live and keeps
%% the hold -- the safe direction -- until its TTL expires, when it is released.
%% The dead request never returns, so the hold is never charged: once released,
%% `reservation_for' reports no active reservation, which `charge' refuses.
restarted_hold_aliasing_a_live_pid_is_kept_until_ttl_then_released_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-alias-hold">>),
    hb_store:start(Store),
    Wallet = ar_wallet:new(),
    Account = hb_util:human_id(ar_wallet:to_address(Wallet)),
    TTL = 300,
    Opts = #{
        store => Store,
        <<"store">> => Store,
        <<"ao-payment-ledger-path">> => <<"/~node-process@1.0/alias-hold-ledger">>,
        <<"ao-payment-reservation-amount">> => 30,
        <<"ao-payment-reservation-ttl-ms">> => TTL
    },
    Request = hb_message:commit(
        #{ <<"path">> => <<"/paid">>, <<"nonce">> => 1 },
        #{ <<"priv-wallet">> => Wallet }
    ),
    Key = request_key(Request, Opts),
    % A live process standing in for the unrelated process that the restarted
    % node's reused pid now names.
    Alias = spawn(fun() -> receive stop -> ok end end),
    Now = erlang:system_time(millisecond),
    Entry = #{
        <<"status">> => <<"reserved">>,
        <<"amount">> => 30,
        <<"created-at">> => Now,
        <<"expires-at">> => Now + TTL,
        <<"owner">> => list_to_binary(pid_to_list(Alias))
    },
    ?assertEqual(ok, store_reservations(Account, #{ Key => Entry }, Opts)),
    % Before the TTL: the aliased owner is alive, so pruning keeps the hold.
    ?assertMatch({ok, _, _}, reservation_for(Account, Key, Opts)),
    {ok, Kept} = load_reservations(Account, Opts),
    ?assertEqual([Key], maps:keys(Kept)),
    ?assertEqual(30, reserved_total(Kept)),
    % After the TTL: pruning releases the hold, freeing its credit. A later
    % charge for the dead request finds no active reservation.
    timer:sleep(TTL + 100),
    ?assertEqual(not_found, reservation_for(Account, Key, Opts)),
    {ok, Released} = load_reservations(Account, Opts),
    ?assertEqual(#{}, Released),
    ?assertEqual(0, reserved_total(Released)),
    Alias ! stop.

%% Two requests from one payer in flight at once over real HTTP: the second
%% admission must not release the first request's live hold, and each request
%% is charged its own price exactly once.
concurrent_admission_keeps_in_flight_hold_test_() ->
    {timeout, 120, fun() ->
        Processor = p4_ledger_processor(<<"simple-pay@1.0">>),
        Extra = #{
            <<"on">> => #{ <<"request">> => Processor, <<"response">> => Processor },
            <<"router-opts">> => #{ <<"offered">> => [
                #{ <<"template">> => <<"/~test-device@1.0/delay">>, <<"price">> => 15 },
                #{ <<"template">> => <<"//small">>, <<"price">> => 10 }
            ]}
        },
        #{ node := Node, opts := Opts, ledger := Ledger, host := Host,
            payer := Payer, payer_wallet := PayerWallet } = p4_ledger_node(50, 20, Extra),
        Holds = fun() ->
            {ok, State} = load_reservations(Payer, Opts),
            lists:sort([
                {hb_maps:get(<<"status">>, E, undefined, #{}),
                    hb_maps:get(<<"quantity">>, E, hb_maps:get(<<"amount">>, E, 0, #{}), #{})}
             || E <- maps:values(State)
            ])
        end,
        Slow = hb_message:commit(
            #{ <<"path">> => <<"/~test-device@1.0/delay">>, <<"duration">> => 6000 },
            #{ <<"priv-wallet">> => PayerWallet }
        ),
        Parent = self(),
        spawn(fun() -> Parent ! {slow_done, hb_http:get(Node, Slow, #{})} end),
        %% The slow request has been admitted and is now executing.
        ?assert(hb_util:wait_until(fun() -> Holds() =:= [{<<"reserved">>, 20}] end, 4000)),
        Small = hb_message:commit(
            #{ <<"path">> => <<"//small">>, <<"small">> => <<"small-ok">> },
            #{ <<"priv-wallet">> => PayerWallet }
        ),
        ?assertEqual({ok, <<"small-ok">>}, hb_http:get(Node, Small, #{})),
        %% The slow request is still in flight and its hold survived.
        ?assertEqual(nothing, receive {slow_done, Early} -> {finished, Early} after 0 -> nothing end),
        ?assertEqual([{<<"charged">>, 10}, {<<"reserved">>, 20}], Holds()),
        ?assertEqual({ok, 40}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        receive {slow_done, SlowRes} -> ?assertMatch({ok, _}, SlowRes)
        after 30000 -> error(slow_request_timed_out)
        end,
        ?assertEqual([{<<"charged">>, 10}, {<<"charged">>, 15}], Holds()),
        ?assertEqual({ok, 25}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual({ok, 25}, read_p4_ledger_balance_at(Ledger, Host, Opts))
    end}.

import_record_survives_fresh_options_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-imports">>),
    hb_store:start(Store),
    Opts = #{ store => Store, <<"store">> => Store },
    Key = <<"token:message">>,
    Payment = #{
        <<"status">> => <<"prepared">>,
        <<"message-id">> => <<"message">>,
        <<"credit-notice">> => #{ <<"signed">> => <<"same-bytes">> }
    },
    ?assertEqual(ok, store_import(Key, Payment, Opts)),
    ?assertEqual({ok, Payment}, load_import(Key, Opts)).

auto_withdraw_configuration_fails_before_local_charge_test() ->
    ?assertMatch(
        {error, #{
            <<"status">> := 500,
            <<"reason">> := <<"unsafe_auto_withdraw_configuration">>
        }},
        apply_charge(
            #{},
            #{},
            <<"/~node-process@1.0/ledger">>,
            <<"payer">>,
            <<"node">>,
            7,
            #{ <<"ao-payment-auto-withdraw">> => true }
        )
    ).

payout_test_options() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"payout-test">>),
    hb_store:start(Store),
    Wallet = ar_wallet:new(),
    Node = hb_util:human_id(ar_wallet:to_address(Wallet)),
    #{
        store => Store, <<"store">> => Store,
        priv_wallet => Wallet, <<"priv-wallet">> => Wallet,
        <<"operator">> => Node, <<"p4-recipient">> => Node,
        <<"ao-payment-token">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"ao-payment-deposit-address">> => Node,
        <<"ao-payment-withdraw-recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"ao-payment-ledger-path">> => <<"/~node-process@1.0/payout-ledger">>,
        <<"ao-payment-reservation-amount">> => 10,
        <<"ao-payment-auto-withdraw">> => true
    }.

%% A ledger ID and its route, for signing a charge with no ledger process.
with_test_ledger(Opts) ->
    Ledger = hb_util:encode(crypto:strong_rand_bytes(32)),
    Opts#{
        <<"ao-payment-ledger">> => Ledger,
        <<"ao-payment-ledger-path">> => <<"/", Ledger/binary, "~process@1.0">>
    }.

ledger_charge_refused_without_ledger_identity_test() ->
    Opts = payout_test_options(),
    Req = #{ <<"account">> => hb_util:encode(crypto:strong_rand_bytes(32)),
        <<"recipient">> => maps:get(<<"p4-recipient">>, Opts), <<"quantity">> => 7 },
    ?assertMatch({error, #{ <<"status">> := 500,
            <<"body">> := <<"AO payment ledger identity is not available.">> }},
        ledger_charge_request(Req, Opts)),
    ?assertMatch({error, #{ <<"status">> := 500 }},
        ledger_charge_request(Req, Opts#{ <<"ao-payment-ledger">> => <<>> })).

payout_test_charge(Opts) ->
    Account = hb_util:encode(crypto:strong_rand_bytes(32)),
    Key = hb_util:encode(crypto:strong_rand_bytes(32)),
    Recipient = maps:get(<<"p4-recipient">>, Opts),
    Req = #{ <<"account">> => Account, <<"recipient">> => Recipient,
        <<"quantity">> => 7 },
    {ok, LedgerCharge} = ledger_charge_request(Req, with_test_ledger(Opts)),
    {ok, State} = mark_reservation_charging(Account, Recipient, 7, Key,
        LedgerCharge, 20, 0,
        #{ Key => #{ <<"status">> => <<"reserved">>, <<"amount">> => 10 } }, Opts),
    {Account, Key, State}.

%% finish_reserved_charge/5, then the payout submission charge/3 makes once the
%% account lock is released.
payout_after_charge(Entry, Account, Key, Success, Opts) ->
    submit_owed_payout(finish_reserved_charge(Entry, Account, Key, Success, Opts), Opts).

payout_intent_is_exact_and_bound_before_debit_test() ->
    Opts = payout_test_options(),
    {Account, Key, State} = payout_test_charge(Opts),
    {ok, State} = load_reservations(Account, Opts),
    Entry = maps:get(Key, State),
    ?assertEqual(<<"charging">>, maps:get(<<"status">>, Entry)),
    Intent = maps:get(<<"payout-intent">>, Entry),
    ?assertEqual(7, maps:get(<<"quantity">>, Intent)),
    ?assertEqual(Account, maps:get(<<"payer">>, Intent)),
    ?assertEqual(Key, maps:get(<<"request-id">>, Intent)),
    ?assertEqual(maps:get(<<"operator">>, Opts), maps:get(<<"node">>, Intent)),
    ?assertEqual(maps:get(<<"ao-payment-token">>, Opts), maps:get(<<"token">>, Intent)),
    {ok, Intent} = payout_intent(Account, maps:get(<<"p4-recipient">>, Opts), 7, Key, Opts),
    ID = maps:get(<<"withdraw-id">>, Intent),
    Changes = [
        {Account, 8, Key, Opts},
        {<<"other-payer">>, 7, Key, Opts},
        {Account, 7, <<"other-request">>, Opts},
        {Account, 7, Key, Opts#{ <<"ao-payment-ledger-path">> => <<"/other">> }},
        {Account, 7, Key, Opts#{ <<"ao-payment-token">> => hb_util:encode(crypto:strong_rand_bytes(32)) }},
        {Account, 7, Key, Opts#{ <<"ao-payment-withdraw-recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)) }}
    ],
    [begin
        {ok, Other} = payout_intent(A, maps:get(<<"p4-recipient">>, O), Q, K, O),
        ?assertNotEqual(ID, maps:get(<<"withdraw-id">>, Other))
    end || {A, Q, K, O} <- Changes].

payout_rejects_self_unreserved_and_wrong_deposit_before_debit_test() ->
    Opts = payout_test_options(),
    Node = maps:get(<<"operator">>, Opts),
    ?assertEqual({error, self_charge_cannot_fund_payout},
        payout_intent(Node, Node, 7, <<"request">>, Opts)),
    ?assertEqual({error, payout_requires_positive_reservation},
        payout_intent(<<"payer">>, Node, 7, <<"request">>,
            Opts#{ <<"ao-payment-reservation-amount">> => 0 })),
    ?assertEqual({error, payout_requires_signed_request},
        payout_intent(<<"payer">>, Node, 7, undefined, Opts)),
    ?assertMatch({error, _},
        payout_intent(<<"payer">>, Node, 7, <<"request">>,
            maps:without([<<"ao-payment-withdraw-recipient">>,
                <<"p4-recipient">>, <<"ao-payment-deposit-address">>], Opts))),
    ?assertEqual({error, payout_deposit_must_be_node_wallet},
        payout_intent(<<"payer">>, Node, 7, <<"request">>,
            Opts#{ <<"ao-payment-deposit-address">> => <<"other">> })),
    ?assertMatch({error, #{ <<"status">> := 403 }},
        payout_intent(<<"payer">>, Node, 7, <<"request">>,
            Opts#{ <<"operator">> => hb_util:encode(crypto:strong_rand_bytes(32)) })).

payout_disabled_keeps_charge_only_state_test() ->
    ?assertNot(auto_withdraw_enabled(#{}, #{})),
    Opts = (payout_test_options())#{ <<"ao-payment-auto-withdraw">> => false },
    {Account, Key, State} = payout_test_charge(Opts),
    ?assertNot(maps:is_key(<<"payout-intent">>, maps:get(Key, State))),
    ok = consume_reservation(Account, Key, 7, State, Opts),
    Success = {ok, #{ <<"unchanged">> => true }},
    ?assertEqual(Success, finish_reserved_charge(maps:get(Key, State), Account, Key, Success, Opts)).

payout_waits_for_durable_charge_and_policy_matches_test() ->
    Opts = payout_test_options(),
    {Account, Key, State} = payout_test_charge(Opts),
    Intent = maps:get(<<"payout-intent">>, maps:get(Key, State)),
    Success = {ok, #{ <<"status">> => <<"already-charged">> }},
    ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"pending">> }}},
        payout_after_charge(maps:get(Key, State), Account, Key, Success, Opts)),
    ?assertEqual(not_found, load_withdrawal(withdrawal_key(Intent), Opts)),
    ok = consume_reservation(Account, Key, 7, State, Opts),
    [begin
        ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"pending">> }}},
            payout_after_charge(maps:get(Key, State), Account, Key, Success, Changed)),
        ?assertEqual(not_found, load_withdrawal(withdrawal_key(Intent), Opts))
    end || Changed <- [
        Opts#{ <<"ao-payment-withdraw-recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)) },
        Opts#{ <<"ao-payment-token">> => hb_util:encode(crypto:strong_rand_bytes(32)) },
        Opts#{ <<"ao-payment-deposit-address">> => <<"different-deposit">> },
        Opts#{ <<"priv-wallet">> => ar_wallet:new() }
    ]].

payout_charged_retry_converges_once_after_reload_test_() ->
    {timeout, 30, fun() ->
        {ok, _} = application:ensure_all_started(hackney),
        ok = hb_http:start(),
        ok = hb_http_client:init_prometheus(),
        {ok, URL, Mock} = hb_mock_server:start([
            {"/", payout, {202, <<"{\"message\":\"Processing DataItem\"}">>}}
        ]),
        try
            Opts = (payout_test_options())#{ <<"ao-payment-submit-url">> => URL },
            {Account, Key, State} = payout_test_charge(Opts),
            ok = consume_reservation(Account, Key, 7, State, Opts),
            RestartOpts = Opts#{ <<"ao-payment-auto-withdraw">> => false },
            Parent = self(), Ref = make_ref(),
            [spawn(fun() -> Parent ! {Ref, payout_after_charge(maps:get(Key, State), Account, Key,
                {ok, #{ <<"status">> => <<"already-charged">> }}, RestartOpts)} end)
                || _ <- lists:seq(1, 4)],
            Results = [receive {Ref, R} -> R after 10000 -> error(timeout) end
                || _ <- lists:seq(1, 4)],
            ?assertEqual(1, length([ok || {ok, #{ <<"payout">> :=
                #{ <<"status">> := <<"submitted">> }}} <- Results])),
            ?assertEqual(3, length([ok || {ok, #{ <<"payout">> :=
                #{ <<"status">> := <<"already-submitted">> }}} <- Results])),
            [Captured] = hb_mock_server:get_requests(payout, 1, Mock),
            Item = ar_bundles:deserialize(maps:get(<<"body">>, Captured)),
            ?assert(ar_bundles:verify_item(Item)),
            ?assertEqual(hb_util:decode(maps:get(<<"ao-payment-token">>, Opts)), Item#tx.target),
            ?assert(lists:member({<<"Quantity">>, <<"7">>}, Item#tx.tags)),
            ?assert(lists:member({<<"Recipient">>, maps:get(<<"ao-payment-withdraw-recipient">>, Opts)}, Item#tx.tags)),
            {ok, Persisted} = load_reservations(Account, Opts),
            ?assertEqual(<<"charged">>, maps:get(<<"status">>, maps:get(Key, Persisted)))
        after hb_mock_server:stop(Mock) end
    end}.

payout_prepared_and_uncertain_submission_never_retries_test() ->
    [begin
        Opts = payout_test_options(),
        {Account, Key, State} = payout_test_charge(Opts),
        Intent = maps:get(<<"payout-intent">>, maps:get(Key, State)),
        ok = consume_reservation(Account, Key, 7, State, Opts),
        Prepared = (prepare_withdrawal(Intent, Opts))#{ <<"status">> => Status },
        ok = store_withdrawal(withdrawal_key(Intent), Prepared, Opts),
        ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"pending">>,
            <<"reason">> := #{ <<"status">> := 503 } }}},
            payout_after_charge(maps:get(Key, State), Account, Key, {ok, #{}}, Opts)),
        {ok, Prepared} = load_withdrawal(withdrawal_key(Intent), Opts)
    end || Status <- [<<"prepared">>, <<"uncertain">>]].

payout_crash_after_acceptance_keeps_prepared_and_never_resubmits_test() ->
    Opts = payout_test_options(),
    {Account, Key, State} = payout_test_charge(Opts),
    Intent = maps:get(<<"payout-intent">>, maps:get(Key, State)),
    Counter = atomics:new(1, []),
    Submit = fun(_, _) -> atomics:add_get(Counter, 1, 1), exit(crash_after_acceptance) end,
    WithdrawalKey = withdrawal_key(Intent),
    ?assertExit(crash_after_acceptance,
        submit_and_store_withdrawal(WithdrawalKey, Intent, Opts, Submit)),
    {ok, #{ <<"status">> := <<"prepared">> }} = load_withdrawal(WithdrawalKey, Opts),
    ok = consume_reservation(Account, Key, 7, State, Opts),
    ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"pending">> }}},
        payout_after_charge(maps:get(Key, State), Account, Key, {ok, #{}}, Opts)),
    ?assertEqual(1, atomics:get(Counter, 1)).

payout_native_ledger_fixture(NoDebit) ->
    {Opts, Payer, PayerWallet, Node, Mock} = payout_native_ledger(NoDebit),
    {Request, Charge} = payout_native_paid_request(Opts, Payer, PayerWallet, 1),
    {Opts, Payer, Request, Charge, Node, Mock}.

%% A P4-admitted paid request (reservation of 10) and its node-signed charge.
payout_native_paid_request(Opts, Payer, PayerWallet, Nonce) ->
    Request = hb_message:commit(#{ <<"path">> => <<"/paid">>, <<"nonce">> => Nonce },
        #{ <<"priv-wallet">> => PayerWallet }),
    {ok, 10} = balance(#{}, #{ <<"target">> => Payer, <<"request">> => Request }, Opts),
    Charge = hb_message:commit(#{
        <<"account">> => Payer, <<"recipient">> => maps:get(<<"p4-recipient">>, Opts),
        <<"quantity">> => 7, <<"request">> => Request
    }, Opts),
    {Request, Charge}.

%% Simulate a crash after the charging intent of `Request' is durable: mark it
%% as the charge path does, without pushing it to the ledger.
payout_native_mark_charging(Opts, Payer, Request, Charge) ->
    Key = request_key(Request, Opts),
    {ok, _, State0} = reservation_for(Payer, Key, Opts),
    State = with_ledger_slot_before(configured_ledger_path(Opts), Key, State0, Opts),
    ?assertMatch(#{ <<"ledger-slot-before">> := _ }, maps:get(Key, State)),
    {ok, LedgerCharge} = ledger_charge_request(Charge, Opts),
    {ok, _} = mark_reservation_charging(Payer, maps:get(<<"p4-recipient">>, Opts), 7,
        Key, LedgerCharge, 50, 0, State, Opts),
    {Key, LedgerCharge}.

payout_native_ledger(NoDebit) ->
    Opts0 = payout_test_options(),
    PayerWallet = ar_wallet:new(),
    Payer = hb_util:human_id(ar_wallet:to_address(PayerWallet)),
    Name = <<"payout-integration-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    Ledger = <<"/~node-process@1.0/", Name/binary>>,
    HBRoot = filename:dirname(filename:dirname(code:which(hb))),
    {ok, TokenScript} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
    {ok, P4Script0} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token-p4.lua"])),
    P4Script = case NoDebit of
        true -> <<"function charge(base, assignment) base.result={status='error'}; return 'ok', base end">>;
        false -> P4Script0
    end,
    {ok, MU, Mock} = hb_mock_server:start([
        {"/", payout, {202, <<"{\"message\":\"Processing DataItem\"}">>}}
    ]),
    Node = hb_http_server:start_node(Opts0#{
        <<"port">> => 0,
        <<"ao-payment-ledger-path">> => Ledger,
        <<"ao-payment-submit-url">> => MU,
        <<"node-processes">> => #{ Name => #{
            <<"device">> => <<"process@1.0">>,
            <<"execution-device">> => <<"lua@5.3a">>,
            <<"scheduler-device">> => <<"scheduler@1.0">>,
            <<"module">> => [
                #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"token.lua">>, <<"body">> => TokenScript },
                #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"p4.lua">>, <<"body">> => P4Script }
            ],
            <<"balance">> => #{ Payer => 50 },
            <<"admin">> => maps:get(<<"operator">>, Opts0)
        }}
    }),
    {hb_http_server:get_opts(), Payer, PayerWallet, Node, Mock}.

payout_native_first_charge_and_terminal_retry_test_() ->
    {timeout, 60, fun() ->
        {Opts, Payer, _Request, Charge, _Node, Mock} = payout_native_ledger_fixture(false),
        try
            ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"submitted">> }}},
                charge(#{}, Charge, Opts)),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(configured_ledger_path(Opts), Payer, Opts)),
            ?assertMatch({ok, #{ <<"status">> := <<"already-charged">>,
                <<"payout">> := #{ <<"status">> := <<"already-submitted">> }}},
                charge(#{}, Charge, Opts)),
            ?assertEqual(1, length(hb_mock_server:get_requests(Mock, payout))),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(configured_ledger_path(Opts), Payer, Opts))
        after hb_mock_server:stop(Mock) end
    end}.

%% HyperBEAM c002b6a6: a ledger takes a message only when its `target' is the
%% assignment's `process', the ledger's signed process ID.
payout_native_charge_targets_its_ledger_test_() ->
    {timeout, 60, fun() ->
        {Opts, Payer, Request, Charge, _Node, Mock} = payout_native_ledger_fixture(false),
        try
            Path = configured_ledger_path(Opts),
            ?assertMatch({ok, _}, charge(#{}, Charge, Opts)),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(Path, Payer, Opts)),
            {terminal, Entry, _} = reservation_for(Payer, request_key(Request, Opts), Opts),
            LedgerCharge = maps:get(<<"ledger-charge">>, Entry),
            ?assert(lists:member(<<"target">>, hb_message:committed(LedgerCharge, all, Opts))),
            {ok, Schedule} = hb_ao:resolve(#{ <<"path">> => <<Path/binary, "/schedule">> }, Opts),
            Assignment = hb_ao:get(<<"assignments/1">>, Schedule, Opts),
            Body = hb_ao:get(<<"body">>, Assignment, Opts),
            ?assertEqual(hb_message:id(LedgerCharge, signed, Opts), hb_message:id(Body, signed, Opts)),
            ?assertEqual(hb_ao:get(<<"process">>, Assignment, Opts), hb_ao:get(<<"target">>, Body, Opts))
        after hb_mock_server:stop(Mock) end
    end}.

payout_native_debit_before_charged_crash_reconciles_test_() ->
    {timeout, 60, fun() ->
        {Opts, Payer, Request, Charge, _Node, Mock} = payout_native_ledger_fixture(false),
        try
            Key = request_key(Request, Opts),
            {ok, _Entry, State} = reservation_for(Payer, Key, Opts),
            Recipient = maps:get(<<"p4-recipient">>, Opts),
            {ok, LedgerCharge} = ledger_charge_request(Charge, Opts),
            {ok, _} = mark_reservation_charging(Payer, Recipient, 7, Key,
                LedgerCharge, 50, 0, State, Opts),
            {ok, _} = apply_ledger_charge(#{}, configured_ledger_path(Opts), LedgerCharge, Opts),
            ?assertEqual([], hb_mock_server:get_requests(Mock, payout)),
            ?assertMatch({ok, #{ <<"status">> := <<"already-charged">>,
                <<"payout">> := #{ <<"status">> := <<"submitted">> }}},
                charge(#{}, Charge, Opts)),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(configured_ledger_path(Opts), Payer, Opts)),
            ?assertEqual(1, length(hb_mock_server:get_requests(Mock, payout)))
        after hb_mock_server:stop(Mock) end
    end}.

%% BugCraft refused-mu-strands-payout (audit F7): the MU refuses the
%% connection, so the debited payout never left the node. Once the MU is back,
%% the operator's retry of the same charge submits it exactly once.
payout_refused_by_mu_is_submitted_once_after_recovery_test_() ->
    {timeout, 120, fun() ->
        {Opts, Payer, _Request, Charge, _Node, Mock} = payout_native_ledger_fixture(false),
        try
            Ledger = configured_ledger_path(Opts),
            Down = Opts#{ <<"ao-payment-submit-url">> => <<"http://127.0.0.1:1">> },
            {ok, First} = charge(#{}, Charge, Down),
            ?assertMatch(#{ <<"payout">> := #{ <<"status">> := <<"pending">> }}, First),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            ?assertEqual([], hb_mock_server:get_requests(Mock, payout)),
            Retry = charge(#{}, Charge, Opts),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            ?assertEqual(1, length(hb_mock_server:get_requests(payout, 1, Mock, 3000))),
            ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"submitted">> }}}, Retry),
            ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"already-submitted">> }}},
                charge(#{}, Charge, Opts)),
            ?assertEqual(1, length(hb_mock_server:get_requests(Mock, payout)))
        after hb_mock_server:stop(Mock) end
    end}.

payout_native_lua_error_without_debit_never_pays_test_() ->
    {timeout, 60, fun() ->
        {Opts, Payer, Request, Charge, _Node, Mock} = payout_native_ledger_fixture(true),
        try
            ?assertMatch({error, _}, charge(#{}, Charge, Opts)),
            ?assertEqual({ok, 50}, read_p4_ledger_balance_at(configured_ledger_path(Opts), Payer, Opts)),
            ?assertEqual([], hb_mock_server:get_requests(Mock, payout)),
            ?assertMatch({terminal, #{ <<"status">> := <<"charging">> }, _},
                reservation_for(Payer, request_key(Request, Opts), Opts)),
            ?assertMatch({error, _}, charge(#{}, Charge, Opts)),
            ?assertEqual([], hb_mock_server:get_requests(Mock, payout))
        after hb_mock_server:stop(Mock) end
    end}.

%% Charge A's intent is durable, then the node crashes before A reaches the
%% ledger. A later charge B of the same price debits once and pays once. The
%% retry of A must not claim B's debit and pay a second time.
payout_native_retry_never_claims_another_charges_debit_test_() ->
    {timeout, 90, fun() ->
        {Opts, Payer, PayerWallet, _Node, Mock} = payout_native_ledger(false),
        try
            Ledger = configured_ledger_path(Opts),
            {RequestA, ChargeA} = payout_native_paid_request(Opts, Payer, PayerWallet, 1),
            {_RequestB, ChargeB} = payout_native_paid_request(Opts, Payer, PayerWallet, 2),
            {KeyA, _} = payout_native_mark_charging(Opts, Payer, RequestA, ChargeA),
            ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"submitted">> }}},
                charge(#{}, ChargeB, Opts)),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            {error, #{ <<"status">> := 503, <<"reason">> := Reason }} =
                charge(#{}, ChargeA, Opts),
            ?assertMatch({_, _}, binary:match(Reason, <<"ledger_charge_not_scheduled">>)),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            ?assertEqual(1, length(hb_mock_server:get_requests(Mock, payout))),
            ?assertMatch({terminal, #{ <<"status">> := <<"charging">> }, _},
                reservation_for(Payer, KeyA, Opts))
        after hb_mock_server:stop(Mock) end
    end}.

%% A crash between the ledger debit and the `charged' record must still
%% reconcile after later activity on the payer's account: the retry commits
%% the charge, releases its hold and pays out once.
payout_native_crashed_charge_reconciles_after_later_payer_activity_test_() ->
    {timeout, 90, fun() ->
        {Opts, Payer, PayerWallet, _Node, Mock} = payout_native_ledger(false),
        try
            Ledger = configured_ledger_path(Opts),
            {Request1, Charge1} = payout_native_paid_request(Opts, Payer, PayerWallet, 1),
            {_Key1, LedgerCharge1} =
                payout_native_mark_charging(Opts, Payer, Request1, Charge1),
            {ok, _} = apply_ledger_charge(#{}, Ledger, LedgerCharge1, Opts),
            {_Request2, Charge2} = payout_native_paid_request(Opts, Payer, PayerWallet, 2),
            ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"submitted">> }}},
                charge(#{}, Charge2, Opts)),
            ?assertEqual({ok, 36}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            Retry = charge(#{}, Charge1, Opts),
            {ok, Reservations} = load_reservations(Payer, Opts),
            ?assertMatch({{ok, #{ <<"status">> := <<"already-charged">> }}, 0, 2},
                {Retry, reserved_total(Reservations),
                    length(hb_mock_server:get_requests(Mock, payout))}),
            ?assertEqual({ok, 36}, read_p4_ledger_balance_at(Ledger, Payer, Opts))
        after hb_mock_server:stop(Mock) end
    end}.

%% With automatic payout off, a first-attempt charge is recorded `charged'
%% only on the ledger's own proof of its debit. Here the real hyper-token
%% ledger rejects the charge (its `admin' is not the node's signing key) yet
%% the push still replies {ok, _}: the charge must fail and keep its hold.
native_charge_rejected_by_ledger_is_not_recorded_charged_test_() ->
    {timeout, 90, fun() ->
        Opts0 = (payout_test_options())#{ <<"ao-payment-auto-withdraw">> => false },
        PayerWallet = ar_wallet:new(),
        Payer = hb_util:human_id(ar_wallet:to_address(PayerWallet)),
        Name = <<"charge-rejected-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
        Ledger = <<"/~node-process@1.0/", Name/binary>>,
        HBRoot = filename:dirname(filename:dirname(code:which(hb))),
        {ok, TokenScript} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
        {ok, P4Script} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token-p4.lua"])),
        _ = hb_http_server:start_node(Opts0#{
            <<"port">> => 0,
            <<"ao-payment-ledger-path">> => Ledger,
            <<"node-processes">> => #{ Name => #{
                <<"device">> => <<"process@1.0">>,
                <<"execution-device">> => <<"lua@5.3a">>,
                <<"scheduler-device">> => <<"scheduler@1.0">>,
                <<"module">> => [
                    #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"token.lua">>, <<"body">> => TokenScript },
                    #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"p4.lua">>, <<"body">> => P4Script }
                ],
                <<"balance">> => #{ Payer => 50 },
                <<"admin">> => hb_util:encode(crypto:strong_rand_bytes(32))
            }}
        }),
        Opts = hb_http_server:get_opts(),
        {Request, Charge} = payout_native_paid_request(Opts, Payer, PayerWallet, 1),
        ?assertMatch({error, #{ <<"status">> := 502 }}, charge(#{}, Charge, Opts)),
        ?assertEqual({ok, 50}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertMatch({terminal, #{ <<"status">> := <<"charging">> }, _},
            reservation_for(Payer, request_key(Request, Opts), Opts))
    end}.

%% Without a hold (reservation amount 0, the default) a charge is answered
%% paid only on the same proof of its debit. A ledger whose `admin' is not the
%% node's signing key replies {ok, _} to the push without debiting: 502, payer
%% 50, nothing recorded. A ledger that takes the node's charge debits once.
native_unreserved_charge_is_paid_only_on_proven_debit_test_() ->
    {timeout, 90, fun() ->
        Charge = fun(LedgerTakesNode) ->
            Opts0 = (payout_test_options())#{
                <<"ao-payment-auto-withdraw">> => false,
                <<"ao-payment-reservation-amount">> => 0
            },
            PayerWallet = ar_wallet:new(),
            Payer = hb_util:human_id(ar_wallet:to_address(PayerWallet)),
            Name = <<"unreserved-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
            Ledger = <<"/~node-process@1.0/", Name/binary>>,
            HBRoot = filename:dirname(filename:dirname(code:which(hb))),
            {ok, TokenScript} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
            {ok, P4Script} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token-p4.lua"])),
            Admin = case LedgerTakesNode of
                true -> maps:get(<<"operator">>, Opts0);
                false -> hb_util:encode(crypto:strong_rand_bytes(32))
            end,
            _ = hb_http_server:start_node(Opts0#{
                <<"port">> => 0,
                <<"ao-payment-ledger-path">> => Ledger,
                <<"node-processes">> => #{ Name => #{
                    <<"device">> => <<"process@1.0">>,
                    <<"execution-device">> => <<"lua@5.3a">>,
                    <<"scheduler-device">> => <<"scheduler@1.0">>,
                    <<"module">> => [
                        #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"token.lua">>, <<"body">> => TokenScript },
                        #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"p4.lua">>, <<"body">> => P4Script }
                    ],
                    <<"balance">> => #{ Payer => 50 },
                    <<"admin">> => Admin
                }}
            }),
            Opts = hb_http_server:get_opts(),
            Request = hb_message:commit(#{ <<"path">> => <<"/paid">> },
                #{ <<"priv-wallet">> => PayerWallet }),
            Result = charge(#{}, hb_message:commit(#{
                <<"account">> => Payer, <<"recipient">> => maps:get(<<"p4-recipient">>, Opts),
                <<"quantity">> => 7, <<"request">> => Request
            }, Opts), Opts),
            {Result, read_p4_ledger_balance_at(Ledger, Payer, Opts),
                reservation_for(Payer, request_key(Request, Opts), Opts)}
        end,
        ?assertMatch({{error, #{ <<"status">> := 502 }}, {ok, 50}, not_found}, Charge(false)),
        ?assertMatch({{ok, _}, {ok, 43}, not_found}, Charge(true))
    end}.

%% The push reply's slot is used only if that slot's assignment carries this
%% charge's signed ID. A reply naming another charge's slot (B, same payer and
%% price, debited) must not prove a charge (A) that never reached the ledger.
pushed_slot_must_carry_this_charge_test_() ->
    {timeout, 90, fun() ->
        {Opts, Payer, PayerWallet, _Node, Mock} = payout_native_ledger(false),
        try
            Ledger = configured_ledger_path(Opts),
            Recipient = maps:get(<<"p4-recipient">>, Opts),
            {RequestA, ChargeA} = payout_native_paid_request(Opts, Payer, PayerWallet, 1),
            {RequestB, ChargeB} = payout_native_paid_request(Opts, Payer, PayerWallet, 2),
            {KeyA, _} = payout_native_mark_charging(Opts, Payer, RequestA, ChargeA),
            {ok, ReplyB} = charge(#{}, ChargeB, Opts),
            SlotB = hb_util:int(maps:get(<<"slot">>, ReplyB)),
            {ok, State} = load_reservations(Payer, Opts),
            EntryA = maps:get(KeyA, State),
            EntryB = maps:get(request_key(RequestB, Opts), State),
            ?assertMatch({error, {ledger_charge_not_scheduled, _}},
                charge_was_applied(Ledger, Payer, Recipient, 7, EntryA, SlotB, Opts)),
            ?assertEqual({ok, SlotB},
                charge_was_applied(Ledger, Payer, Recipient, 7, EntryB, SlotB, Opts)),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(Ledger, Payer, Opts))
        after hb_mock_server:stop(Mock) end
    end}.

ledger_slot_record_is_best_effort_test() ->
    State = #{ <<"request">> => #{ <<"status">> => <<"reserved">> } },
    ?assertEqual(State, with_ledger_slot_before(
        <<"/~node-process@1.0/no-ledger">>, <<"request">>, State, #{}
    )).

%% A transient failure to read a slot's cached state must not decide a charge:
%% the read is retried as the balance read is. A state that cannot be read
%% after every attempt, or that holds a malformed balance, is still an error.
ledger_slot_state_read_is_retried_test() ->
    Ledger = <<"/~node-process@1.0/slot-retry">>,
    Calls = atomics:new(1, []),
    Read = fun(Failures, Reply) ->
        fun(#{ <<"path">> := <<"/~node-process@1.0/slot-retry/compute&slot=4">> }, _) ->
            case atomics:add_get(Calls, 1, 1) =< Failures of
                true -> {error, transient};
                false -> Reply
            end
        end
    end,
    State = {ok, #{ <<"balance">> => #{ <<"payer">> => 43, <<"node">> => 7 } }},
    ?assertEqual({ok, [43, 7]}, ledger_balances_at_slot(Ledger, [<<"payer">>, <<"node">>],
        4, #{}, Read(?LEDGER_READ_ATTEMPTS - 1, State), ?LEDGER_READ_ATTEMPTS)),
    ?assertEqual(?LEDGER_READ_ATTEMPTS, atomics:exchange(Calls, 1, 0)),
    ?assertMatch({error, {ledger_state_unavailable, 4, _}},
        ledger_balances_at_slot(Ledger, [<<"payer">>], 4, #{},
            Read(?LEDGER_READ_ATTEMPTS, State), ?LEDGER_READ_ATTEMPTS)),
    ?assertEqual(?LEDGER_READ_ATTEMPTS, atomics:exchange(Calls, 1, 0)),
    ?assertMatch({error, _}, ledger_balances_at_slot(Ledger, [<<"payer">>], 4, #{},
        Read(0, {ok, #{ <<"balance">> => #{ <<"payer">> => <<"4.5">> } }}),
        ?LEDGER_READ_ATTEMPTS)),
    ?assertEqual(1, atomics:get(Calls, 1)).

%% BugCraft mu-call-in-account-lock (audit F82): while the payout POST waits
%% on an MU that accepted the connection and never answers, the payer's
%% account lock is free. The timed-out payout stays uncertain and unsent again.
payout_slow_mu_does_not_hold_payer_account_lock_test_() ->
    {timeout, 150, fun() ->
        {ok, Listen} = gen_tcp:listen(0, [binary, {active, false}, {reuseaddr, true}]),
        {ok, Port} = inet:port(Listen),
        Parent = self(), Ref = make_ref(),
        Hold = spawn(fun Loop() ->
            case gen_tcp:accept(Listen) of
                {ok, _Sock} -> Parent ! {Ref, mu_connected}, Loop();
                _ -> ok
            end
        end),
        ok = gen_tcp:controlling_process(Listen, Hold),
        Slow = <<"http://127.0.0.1:", (integer_to_binary(Port))/binary>>,
        {Opts, Payer, _Request, Charge, _Node, Mock} = payout_native_ledger_fixture(false),
        try
            Ledger = configured_ledger_path(Opts),
            spawn(fun() ->
                Parent ! {Ref, charge(#{}, Charge, Opts#{ <<"ao-payment-submit-url">> => Slow })}
            end),
            receive {Ref, mu_connected} -> ok after 30000 -> error(payout_not_posted) end,
            T0 = erlang:monotonic_time(millisecond),
            {ok, _} = balance(#{}, #{ <<"target">> => Payer }, Opts),
            Waited = erlang:monotonic_time(millisecond) - T0,
            ?assertMatch(Ms when Ms < 2000, Waited),
            ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"pending">> }}},
                receive {Ref, R} when R =/= mu_connected -> R after 60000 -> timeout end),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"pending">> }}},
                charge(#{}, Charge, Opts)),
            ?assertEqual([], hb_mock_server:get_requests(Mock, payout))
        after
            hb_mock_server:stop(Mock),
            exit(Hold, kill)
        end
    end}.

%% A replayed message makes the native hyper-token ledger fail every later
%% computation (HyperBEAM scripts/hyper-token.lua:500-506). Ledger reads then
%% return the device's 503 error instead of crashing on `{failure, _}'.
ledger_read_failure_is_a_clean_error_test_() ->
    {timeout, 90, fun() ->
        {Opts, Payer, _Request, _Charge, Node, Mock} =
            payout_native_ledger_fixture(false),
        try
            Ledger = configured_ledger_path(Opts),
            {ok, Process} = hb_ao:resolve(
                #{ <<"device">> => <<"node-process@1.0">> },
                lists:last(binary:split(Ledger, <<"/">>, [global])),
                Opts
            ),
            Notice = prepare_credit_notice(#{
                <<"ledger">> => hb_util:human_id(hb_message:id(Process, signed, Opts)),
                <<"token">> => maps:get(<<"ao-payment-token">>, Opts),
                <<"recipient">> => Payer, <<"sender">> => Payer,
                <<"quantity">> => 1, <<"message-id">> => <<"replayed-notice">>
            }, Opts),
            [{ok, _} = hb_http:post(strip_trailing_slash(Node),
                <<Ledger/binary, "/schedule">>, Notice, #{}) || _ <- [1, 2]],
            Failed = <<"Local payment ledger computation failed.">>,
            ?assertMatch({error, #{ <<"status">> := 503, <<"body">> := Failed }},
                read_ledger_balance_at(Ledger, Payer, Opts)),
            ?assertMatch({error, #{ <<"status">> := 503, <<"body">> := Failed }},
                read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            % Import settlement reports the failure at once instead of
            % polling the failed ledger until the settlement timeout.
            {Micros, Settled} = timer:tc(fun() ->
                await_imported_payment(
                    #{ <<"ledger-path">> => Ledger, <<"recipient">> => Payer,
                        <<"quantity">> => <<"1">>, <<"balance-before">> => 0 },
                    Opts#{ <<"ao-payment-settlement-timeout-ms">> => 30000 }
                )
            end),
            ?assertMatch({error, #{ <<"status">> := 503, <<"body">> := Failed }},
                Settled),
            ?assert(Micros < 15000000)
        after hb_mock_server:stop(Mock) end
    end}.

request_scope_signing_uses_registered_node_wallet_test_() ->
    {timeout, 30, fun() ->
        Opts0 = payout_test_options(),
        _Node = hb_http_server:start_node(Opts0#{ <<"port">> => 0 }),
        Full = hb_http_server:get_opts(),
        RequestOpts = maps:without([priv_wallet, <<"priv-wallet">>, <<"identities">>], Full),
        Node = maps:get(<<"operator">>, Opts0),
        Payment = #{ <<"ledger">> => hb_util:encode(crypto:strong_rand_bytes(32)),
            <<"token">> => maps:get(<<"ao-payment-token">>, Opts0),
            <<"sender">> => hb_util:encode(crypto:strong_rand_bytes(32)),
            <<"recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)),
            <<"message-id">> => <<"signed-credit">>, <<"quantity">> => 7 },
        Credit = prepare_credit_notice(Payment, RequestOpts),
        ?assertEqual([Node], verified_message_signers(Credit, Full)),
        Prepared = prepare_withdrawal(#{ <<"token">> => maps:get(<<"ao-payment-token">>, Opts0),
            <<"recipient">> => maps:get(<<"ao-payment-withdraw-recipient">>, Opts0),
            <<"quantity">> => 7 }, RequestOpts),
        Item = maps:get(<<"signed-item">>, Prepared),
        ?assert(ar_bundles:verify_item(Item)),
        ?assertEqual(Node, hb_util:human_id(ar_wallet:to_address(Item#tx.owner, Item#tx.signature_type)))
    end}.

%% docs/p4-interop.md's metered composition through native p4 and a real Lua
%% ledger: simple-pay at the reservation amount, then metering with
%% `metering-default-estimate' 0, and metering alone on the response. A funded
%% payer is served and charged the metered price exactly once. With metering's
%% default estimate (1), the second hook asks the ledger again for a request
%% that already holds a reservation, gets 0, and every funded request is 402.
documented_two_hook_metering_composition_test_() ->
    {timeout, 180, fun() ->
        Cap = 10000,
        Funds = 20000,
        HBRoot = filename:dirname(filename:dirname(code:which(hb))),
        {ok, TokenScript} =
            file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
        {ok, P4Script} =
            file:read_file(filename:join([HBRoot, "scripts", "hyper-token-p4.lua"])),
        P4 = fun(Pricing) ->
            #{
                <<"device">> => <<"p4@1.0">>,
                <<"ledger-device">> => <<"ao-payment@1.12">>,
                <<"pricing-device">> => Pricing
            }
        end,
        Run = fun(MeteringOpts) ->
            Store = hb_test_utils:test_store(hb_store_volatile, <<"two-hook-metering">>),
            hb_store:start(Store),
            HostWallet = ar_wallet:new(),
            Host = hb_util:human_id(ar_wallet:to_address(HostWallet)),
            PayerWallet = ar_wallet:new(),
            Payer = hb_util:human_id(ar_wallet:to_address(PayerWallet)),
            Name = <<"two-hook-ledger-",
                (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
            Ledger = <<"/~node-process@1.0/", Name/binary>>,
            Node = hb_http_server:start_node(MeteringOpts#{
                store => Store, <<"store">> => Store,
                priv_wallet => HostWallet, <<"priv-wallet">> => HostWallet,
                <<"port">> => 0,
                <<"operator">> => Host, <<"p4-recipient">> => Host,
                <<"ao-payment-token">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"ao-payment-deposit-address">> => Host,
                <<"ao-payment-ledger-path">> => Ledger,
                <<"ao-payment-reservation-amount">> => Cap,
                <<"ao-payment-auto-withdraw">> => false,
                <<"p4-non-chargable-routes">> => [
                    #{ <<"template">> => <<"/~node-process@1.0/*">> },
                    #{ <<"template">> => <<"/~p4@1.0/balance">> }
                ],
                <<"router-opts">> => #{ <<"offered">> => [
                    #{ <<"template">> => <<"//greeting">>, <<"price">> => Cap }
                ]},
                <<"metering-rates">> => #{
                    <<"request-bytes">> => 1,
                    <<"beam-reductions">> => 0
                },
                <<"on">> => #{
                    <<"request">> => [P4(<<"simple-pay@1.0">>), P4(<<"metering@1.0">>)],
                    <<"response">> => P4(<<"metering@1.0">>)
                },
                <<"node-processes">> => #{ Name => #{
                    <<"device">> => <<"process@1.0">>,
                    <<"execution-device">> => <<"lua@5.3a">>,
                    <<"scheduler-device">> => <<"scheduler@1.0">>,
                    <<"module">> => [
                        #{ <<"content-type">> => <<"text/x-lua">>,
                            <<"name">> => <<"token.lua">>, <<"body">> => TokenScript },
                        #{ <<"content-type">> => <<"text/x-lua">>,
                            <<"name">> => <<"p4.lua">>, <<"body">> => P4Script }
                    ],
                    <<"balance">> => #{ Payer => Funds },
                    <<"admin">> => Host
                }}
            }),
            Opts = hb_http_server:get_opts(),
            Request = hb_message:commit(
                #{ <<"path">> => <<"//greeting">>, <<"greeting">> => <<"Hello, world!">> },
                #{ <<"priv-wallet">> => PayerWallet }
            ),
            Res = hb_http:get(Node, Request, #{}),
            {ok, Holds} = load_reservations(Payer, Opts),
            {
                Res,
                read_p4_ledger_balance_at(Ledger, Payer, Opts),
                read_p4_ledger_balance_at(Ledger, Host, Opts),
                maps:values(Holds)
            }
        end,
        %% The documented composition: served, and charged exactly once.
        {Served, {ok, PayerAfter}, {ok, NodeAfter}, [Charged]} =
            Run(#{ <<"metering-default-estimate">> => 0 }),
        ?assertEqual({ok, <<"Hello, world!">>}, Served),
        ?assertMatch(#{ <<"status">> := <<"charged">> }, Charged),
        Price = maps:get(<<"quantity">>, Charged),
        ?assert(Price > 0 andalso Price =< Cap),
        ?assertEqual(Funds - Price, PayerAfter),
        ?assertEqual(Price, NodeAfter),
        %% Without the zero estimate the funded payer is refused.
        {{error, Refused}, {ok, Funds}, {ok, 0}, [Unused]} = Run(#{}),
        ?assertEqual(402, hb_maps:get(<<"status">>, Refused, undefined, #{})),
        ?assertMatch(#{ <<"status">> := <<"reserved">>, <<"amount">> := Cap }, Unused)
    end}.

payment_expected(RequestedRecipient) ->
    #{
        <<"token">> => <<"ao-token">>,
        <<"message-id">> => <<"message-id">>,
        <<"ledger">> => <<"ledger">>,
        <<"deposit-address">> => <<"node-address">>,
        <<"sender">> => <<"sender">>,
        <<"quantity">> => <<"1">>,
        <<"requested-recipient">> => RequestedRecipient
    }.

credit_notice(ExtraTags) ->
    #{
        <<"Tags">> => [
            tag(<<"Reference">>, <<"notice-reference">>)
            | ExtraTags
        ]
    }.

tag(Name, Value) ->
    #{ <<"name">> => Name, <<"value">> => Value }.

%% The node's default primary store is LMDB, whose writes `elmdb' buffers until
%% its next timed commit. A node killed (OOM, low-memory killer, power loss)
%% just after the MU accepts a transfer must still find the withdrawal intent,
%% so a retry of the same withdraw-id never signs or submits a second transfer.
withdrawal_intent_survives_node_kill_test_() ->
    {timeout, 120, fun() ->
        {ok, _} = application:ensure_all_started(hackney),
        ok = hb_http:start(),
        ok = hb_http_client:init_prometheus(),
        {ok, MU, Mock} = hb_mock_server:start([
            {"/", submit, {202, <<"{\"message\":\"Processing DataItem\"}">>}}
        ]),
        Dir = list_to_binary(filename:absname(
            "cache-TEST/ao-payment-kill-" ++
                integer_to_list(erlang:unique_integer([positive])))),
        Store = #{ <<"store-module">> => hb_store_lmdb, <<"name">> => Dir },
        Wallet = ar_wallet:new(),
        Recipient = hb_util:encode(crypto:strong_rand_bytes(32)),
        NodeMsg = hb_private:set(
            #{
                store => Store, <<"store">> => Store,
                priv_wallet => Wallet, <<"priv-wallet">> => Wallet,
                <<"ao-payment-withdraw-recipient">> => Recipient,
                <<"ao-payment-submit-url">> => MU
            },
            <<"ao-payment-withdraw-secret">>, <<"kill-secret">>, #{}),
        Req = #{
            <<"recipient">> => Recipient, <<"quantity">> => <<"7">>,
            <<"withdraw-id">> => <<"kill-withdrawal">>,
            <<"withdraw-secret">> => <<"kill-secret">>
        },
        Root = code:root_dir(),
        Paths = [P || P <- code:get_path(), not lists:prefix(Root, P)],
        Peer =
            case peer:start(#{ connection => standard_io,
                    args => lists:append([["-pa", P] || P <- Paths]) }) of
                {ok, P0} -> P0;
                {ok, P0, _} -> P0
            end,
        % The peer runs the source module: the packaged test copy renames
        % literal module atoms, so the name is built at runtime.
        Src = list_to_atom("dev_" ++ "aopayment"),
        try
            case code:get_object_code(Src) of
                {Src, Bin, File} ->
                    {module, Src} =
                        peer:call(Peer, code, load_binary, [Src, File, Bin]);
                error -> ok
            end,
            OsPid = peer:call(Peer, os, getpid, []),
            _ = peer:call(Peer, hb_store, start, [Store], 60000),
            {ok, #{ <<"status">> := <<"submitted">>, <<"message-id">> := Sent }} =
                peer:call(Peer, Src, withdraw, [#{}, Req, NodeMsg], 60000),
            ?assertEqual(1, length(hb_mock_server:get_requests(submit, 1, Mock))),
            Mon = erlang:monitor(process, Peer),
            _ = os:cmd("kill -9 " ++ OsPid),
            receive {'DOWN', Mon, process, Peer, _} -> ok
            after 30000 -> error(peer_not_killed)
            end,
            % The intent of the accepted transfer survives, and the retry
            % submits nothing new (it may report the outcome as uncertain).
            Loaded = load_withdrawal(<<"kill-withdrawal">>, NodeMsg),
            Retry = withdraw(#{}, Req, NodeMsg),
            ?assertMatch(
                {{ok, #{ <<"message-id">> := Sent }}, 1},
                {Loaded, length(hb_mock_server:get_requests(Mock, submit))}),
            ?assertNotMatch({ok, #{ <<"status">> := <<"submitted">> }}, Retry)
        after
            catch peer:stop(Peer),
            hb_mock_server:stop(Mock)
        end
    end}.

%% The charge intent (with its payout intent) and the import intent are
%% committed before the ledger is pushed or the Credit-Notice is scheduled:
%% `elmdb' holds no uncommitted write at those points.
charge_and_import_intents_commit_before_ledger_effects_test_() ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(hackney),
        ok = hb_http:start(),
        ok = hb_http_client:init_prometheus(),
        Store = #{
            <<"store-module">> => hb_store_lmdb,
            <<"name">> => list_to_binary(filename:absname(
                "cache-TEST/ao-payment-commit-" ++
                    integer_to_list(erlang:unique_integer([positive])))),
            <<"flush-every">> => 0
        },
        ok = hb_store:start(Store),
        #{ <<"db">> := DB } = hb_store:find(Store),
        Opts = (payout_test_options())#{ store => Store, <<"store">> => Store },
        {_Account, _Key, _State} = payout_test_charge(Opts),
        Charging = elmdb:overlay_count(DB),
        Self = self(),
        {ok, Node, Mock} = hb_mock_server:start([
            {"/[...]", schedule, fun(_Req) ->
                Self ! {scheduled, elmdb:overlay_count(DB)},
                {200, <<>>}
            end}
        ]),
        % The import reads its balance-before from a ledger path that resolves
        % (an unresolvable one is refused before anything is scheduled).
        Name = <<"ao-payment-commit-ledger-",
            (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
        HBRoot = filename:dirname(filename:dirname(code:which(hb))),
        {ok, TokenScript} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
        try
            Payment = #{
                <<"token">> => maps:get(<<"ao-payment-token">>, Opts),
                <<"message-id">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"ledger">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"ledger-path">> => <<"/~node-process@1.0/", Name/binary>>,
                <<"sender">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"quantity">> => <<"7">>
            },
            ImportOpts = Opts#{
                ao_payment_node => Node, <<"ao-payment-node">> => Node,
                <<"ao-payment-settlement-timeout-ms">> => 1,
                <<"node-processes">> => #{ Name => #{
                    <<"device">> => <<"process@1.0">>,
                    <<"execution-device">> => <<"lua@5.3a">>,
                    <<"scheduler-device">> => <<"scheduler@1.0">>,
                    <<"module">> => [
                        #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"token.lua">>, <<"body">> => TokenScript }
                    ],
                    <<"balance">> => #{},
                    <<"admin">> => maps:get(<<"operator">>, Opts)
                }}
            },
            _ = ingest_verified_payment(payment_key(Payment), Payment, ImportOpts),
            Scheduled = receive {scheduled, N} -> N after 10000 -> not_scheduled end,
            ?assertEqual({0, 0}, {Charging, Scheduled})
        after hb_mock_server:stop(Mock) end
    end}.

%% A failed intent commit stops the side effect it guards. An LMDB map too
%% small for the intent record makes the commit fail (MDB_MAP_FULL): the
%% withdrawal is not submitted, the Credit-Notice is not scheduled, and the
%% charge is not marked charging, so it is not pushed.
failed_intent_commit_sends_nothing_test_() ->
    {timeout, 60, fun() ->
        {ok, _} = application:ensure_all_started(hackney),
        ok = hb_http:start(),
        ok = hb_http_client:init_prometheus(),
        {ok, URL, Mock} = hb_mock_server:start([
            {"/", submit, {202, <<"{\"message\":\"Processing DataItem\"}">>}},
            {"/[...]", schedule, {200, <<>>}}
        ]),
        FullOpts = fun(Tag) ->
            Store = #{
                <<"store-module">> => hb_store_lmdb,
                <<"name">> => list_to_binary(filename:absname(
                    "cache-TEST/ao-payment-full-" ++ Tag ++ "-" ++
                        integer_to_list(erlang:unique_integer([positive])))),
                <<"capacity">> => 8192,
                <<"flush-every">> => 0
            },
            ok = hb_store:start(Store),
            (payout_test_options())#{ store => Store, <<"store">> => Store }
        end,
        try
            Recipient = hb_util:encode(crypto:strong_rand_bytes(32)),
            WithdrawOpts = hb_private:set(
                (FullOpts("withdraw"))#{
                    <<"ao-payment-withdraw-recipient">> => Recipient,
                    <<"ao-payment-submit-url">> => URL
                },
                <<"ao-payment-withdraw-secret">>, <<"full-secret">>, #{}),
            ?assertMatch({error, #{ <<"status">> := 500 }},
                withdraw(#{}, #{
                    <<"recipient">> => Recipient, <<"quantity">> => <<"7">>,
                    <<"withdraw-id">> => <<"full-withdrawal">>,
                    <<"withdraw-secret">> => <<"full-secret">>
                }, WithdrawOpts)),
            ImportOpts = (FullOpts("import"))#{
                ao_payment_node => URL, <<"ao-payment-node">> => URL,
                <<"ao-payment-settlement-timeout-ms">> => 1
            },
            Payment = #{
                <<"token">> => maps:get(<<"ao-payment-token">>, ImportOpts),
                <<"message-id">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"ledger">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"ledger-path">> => <<"/~node-process@1.0/ao-payment-full-ledger">>,
                <<"sender">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"recipient">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"quantity">> => <<"7">>
            },
            ?assertMatch({error, #{ <<"status">> := 500 }},
                ingest_verified_payment(payment_key(Payment), Payment, ImportOpts)),
            ChargeOpts = FullOpts("charge"),
            Account = hb_util:encode(crypto:strong_rand_bytes(32)),
            Key = hb_util:encode(crypto:strong_rand_bytes(32)),
            Node = maps:get(<<"p4-recipient">>, ChargeOpts),
            {ok, LedgerCharge} = ledger_charge_request(#{ <<"account">> => Account,
                <<"recipient">> => Node, <<"quantity">> => 7 }, with_test_ledger(ChargeOpts)),
            ?assertMatch({error, _},
                mark_reservation_charging(Account, Node, 7, Key, LedgerCharge, 20, 0,
                    #{ Key => #{ <<"status">> => <<"reserved">>, <<"amount">> => 10 } },
                    ChargeOpts)),
            ?assertEqual({[], []}, {
                hb_mock_server:get_requests(Mock, submit),
                hb_mock_server:get_requests(Mock, schedule)
            })
        after hb_mock_server:stop(Mock) end
    end}.

%% Auto-payout node (payout_test_options: reservation cap 10, operator = node
%% wallet = deposit address) whose real hyper-token ledger also accepts this
%% device's AO import Credit-Notices. Payer starts with 50 and holds 10 for
%% one signed request.
payout_native_import_fixture() ->
    Opts0 = payout_test_options(),
    Token = maps:get(<<"ao-payment-token">>, Opts0),
    Operator = maps:get(<<"operator">>, Opts0),
    PayerWallet = ar_wallet:new(),
    Payer = hb_util:human_id(ar_wallet:to_address(PayerWallet)),
    Name = <<"payout-import-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
    Ledger = <<"/~node-process@1.0/", Name/binary>>,
    HBRoot = filename:dirname(filename:dirname(code:which(hb))),
    {ok, TokenScript} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
    {ok, P4Script} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token-p4.lua"])),
    {ok, MU, Mock} = hb_mock_server:start([
        {"/", payout, {202, <<"{\"message\":\"Processing DataItem\"}">>}}
    ]),
    NodeURL0 = hb_http_server:start_node(Opts0#{
        <<"port">> => 0,
        <<"ao-payment-ledger-path">> => Ledger,
        <<"ao-payment-submit-url">> => MU,
        <<"ao-payment-settlement-timeout-ms">> => 5000,
        <<"ao-payment-settlement-poll-ms">> => 50,
        <<"node-processes">> => #{ Name => #{
            <<"device">> => <<"process@1.0">>,
            <<"execution-device">> => <<"lua@5.3a">>,
            <<"scheduler-device">> => <<"scheduler@1.0">>,
            <<"module">> => [
                #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"token.lua">>, <<"body">> => TokenScript },
                #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"p4.lua">>, <<"body">> => P4Script }
            ],
            <<"balance">> => #{ Payer => 50 },
            <<"admin">> => Operator,
            <<"token">> => Token
        }}
    }),
    NodeURL = strip_trailing_slash(NodeURL0),
    Opts1 = (hb_http_server:get_opts())#{ <<"ao-payment-node">> => NodeURL },
    {ok, LedgerMsg} = hb_ao:resolve(#{ <<"device">> => <<"node-process@1.0">> }, Name, Opts1),
    LedgerID = hb_util:human_id(hb_message:id(LedgerMsg, signed, Opts1)),
    Opts = Opts1#{ <<"ao-payment-ledger">> => LedgerID },
    Request = hb_message:commit(#{ <<"path">> => <<"/paid">> }, #{ <<"priv-wallet">> => PayerWallet }),
    {ok, 10} = balance(#{}, #{ <<"target">> => Payer, <<"request">> => Request }, Opts),
    Charge = hb_message:commit(#{
        <<"account">> => Payer, <<"recipient">> => maps:get(<<"p4-recipient">>, Opts0),
        <<"quantity">> => 7, <<"request">> => Request
    }, Opts),
    #{ opts => Opts, payer => Payer, request => Request, charge => Charge,
        mock => Mock, ledger_id => LedgerID, token => Token }.

%% A verified AO deposit by the payer is imported while the payer's paid request
%% is being charged. ingest/3 takes only the payment lock, so its Credit-Notice
%% can land between the charge's before-balance read and its confirmation.
%% The steps below are charge_locked/7's own, in order (reservation_for,
%% balance reads, mark_reservation_charging, complete_prepared_charge), with
%% the real ingest path (ingest_verified_payment/3 under the payment lock)
%% landing in that window. The debit happens; it must be recorded as charged
%% and the payout sent once.
payout_native_credit_during_confirm_keeps_charge_test_() ->
    {timeout, 90, fun() ->
        F = payout_native_import_fixture(),
        Opts = maps:get(opts, F),
        Payer = maps:get(payer, F),
        Mock = maps:get(mock, F),
        LedgerPath = configured_ledger_path(Opts),
        Recipient = maps:get(<<"p4-recipient">>, Opts),
        try
            Key = request_key(maps:get(request, F), Opts),
            {ok, _Hold, State0} = reservation_for(Payer, Key, Opts),
            {ok, PayerBefore} = read_p4_ledger_balance_at(LedgerPath, Payer, Opts),
            {ok, RecipientBefore} = read_p4_ledger_balance_at(LedgerPath, Recipient, Opts),
            {ok, LedgerCharge} = ledger_charge_request(maps:get(charge, F), Opts),
            {ok, Charging} = mark_reservation_charging(Payer, Recipient, 7, Key,
                LedgerCharge, PayerBefore, RecipientBefore, State0, Opts),
            % The payer's 25-unit AO deposit is imported (as ingest/3 does after verify/3).
            Payment = #{
                <<"token">> => maps:get(token, F),
                <<"message-id">> => hb_util:encode(crypto:strong_rand_bytes(32)),
                <<"ledger">> => maps:get(ledger_id, F),
                <<"ledger-path">> => normalize_route(LedgerPath),
                <<"sender">> => Payer, <<"recipient">> => Payer,
                <<"quantity">> => <<"25">>, <<"notice-reference">> => undefined
            },
            PaymentKey = payment_key(Payment),
            ?assertMatch({ok, #{ <<"status">> := <<"imported">> }},
                with_payment_lock(PaymentKey,
                    fun() -> ingest_verified_payment(PaymentKey, Payment, Opts) end)),
            ?assertEqual({ok, 75}, read_p4_ledger_balance_at(LedgerPath, Payer, Opts)),
            % The charge continues: ledger push, then confirmation.
            % charge/3 submits the owed payout once the account lock is released.
            Result = submit_owed_payout(complete_prepared_charge(#{}, LedgerPath, Payer, 7, Key,
                LedgerCharge, Charging, Opts), Opts),
            Retry = charge(#{}, maps:get(charge, F), Opts),
            % p4's public balance query (signed request, no outer target): available credit.
            {ok, Available} = balance(#{}, #{ <<"request">> => maps:get(request, F) }, Opts),
            io:format(standard_error,
                "~ncredit-during-confirm charge=~p~nretry=~p~npayer=~p available=~p payouts=~p reservation-status=~p~n",
                [Result, Retry,
                 read_p4_ledger_balance_at(LedgerPath, Payer, Opts), Available,
                 length(hb_mock_server:get_requests(Mock, payout)),
                 case reservation_for(Payer, Key, Opts) of
                     {_, E, _} -> maps:get(<<"status">>, E); O -> O end]),
            % The debit landed: 50 + 25 - 7.
            ?assertEqual({ok, 68}, read_p4_ledger_balance_at(LedgerPath, Payer, Opts)),
            ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"submitted">> }}}, Result),
            ?assertEqual(1, length(hb_mock_server:get_requests(Mock, payout))),
            ?assertMatch({terminal, #{ <<"status">> := <<"charged">> }, _},
                reservation_for(Payer, Key, Opts)),
            % No hold remains once the request is charged.
            ?assertEqual(68, Available)
        after hb_mock_server:stop(maps:get(mock, F)) end
    end}.

%% A ledger path that does not resolve (the `key~device' form, which this
%% HyperBEAM reads as a cache reference) is an error naming the setting, never
%% a balance of 0. The README form reads the funded balance, and an account
%% the ledger does not hold still reads 0.
unresolved_ledger_path_is_an_error_not_zero_test_() ->
    {timeout, 90, fun() ->
        Opts0 = payout_test_options(),
        PayerWallet = ar_wallet:new(),
        Payer = hb_util:human_id(ar_wallet:to_address(PayerWallet)),
        Unknown = hb_util:encode(crypto:strong_rand_bytes(32)),
        Name = <<"path-ledger-", (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
        Readme = <<"/~node-process@1.0/", Name/binary>>,
        Unresolvable = <<"/", Name/binary, "~node-process@1.0">>,
        HBRoot = filename:dirname(filename:dirname(code:which(hb))),
        {ok, TokenScript} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
        {ok, P4Script} = file:read_file(filename:join([HBRoot, "scripts", "hyper-token-p4.lua"])),
        _Node = hb_http_server:start_node(Opts0#{
            <<"port">> => 0,
            <<"ao-payment-ledger-path">> => Unresolvable,
            <<"node-processes">> => #{ Name => #{
                <<"device">> => <<"process@1.0">>,
                <<"execution-device">> => <<"lua@5.3a">>,
                <<"scheduler-device">> => <<"scheduler@1.0">>,
                <<"module">> => [
                    #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"token.lua">>, <<"body">> => TokenScript },
                    #{ <<"content-type">> => <<"text/x-lua">>, <<"name">> => <<"p4.lua">>, <<"body">> => P4Script }
                ],
                <<"balance">> => #{ Payer => 50 },
                <<"admin">> => maps:get(<<"operator">>, Opts0)
            }}
        }),
        Opts = hb_http_server:get_opts(),
        ?assertEqual({ok, 50}, read_p4_ledger_balance_at(Readme, Payer, Opts)),
        ?assertEqual({ok, 0}, read_p4_ledger_balance_at(Readme, Unknown, Opts)),
        ?assertEqual({ok, 50}, read_ledger_balance_at(Readme, Payer, Opts)),
        ?assertEqual({ok, 0}, read_ledger_balance_at(Readme, Unknown, Opts)),
        Request = hb_message:commit(
            #{ <<"path">> => <<"/paid">> },
            #{ <<"priv-wallet">> => PayerWallet }
        ),
        [?assertMatch(
            {error, #{
                <<"status">> := 500,
                <<"setting">> := <<"ao-payment-ledger-path">>
            }},
            Read
        ) || Read <- [
            read_p4_ledger_balance_at(Unresolvable, Payer, Opts),
            read_ledger_balance_at(Unresolvable, Payer, Opts),
            balance(#{}, #{ <<"target">> => Payer, <<"request">> => Request }, Opts)
        ]]
    end}.

%% Automatic payout needs an explicit `ao-payment-withdraw-recipient' that is
%% not the node wallet. The `p4-recipient' and deposit-address fallbacks of the
%% manual route would make every payout a node-to-node self-transfer.
payout_requires_explicit_external_beneficiary_test() ->
    Opts = payout_test_options(),
    Node = maps:get(<<"operator">>, Opts),
    NoBeneficiary = maps:remove(<<"ao-payment-withdraw-recipient">>, Opts),
    ?assertEqual({error, payout_requires_beneficiary},
        payout_intent(<<"payer">>, Node, 7, <<"request">>, NoBeneficiary)),
    ?assertEqual({error, payout_requires_beneficiary},
        payout_intent(<<"payer">>, Node, 7, <<"request">>,
            maps:remove(<<"p4-recipient">>, NoBeneficiary))),
    ?assertEqual({error, payout_beneficiary_is_node_wallet},
        payout_intent(<<"payer">>, Node, 7, <<"request">>,
            Opts#{ <<"ao-payment-withdraw-recipient">> => Node })),
    ?assertMatch({ok, #{ <<"recipient">> := _ }},
        payout_intent(<<"payer">>, Node, 7, <<"request">>, Opts)).

%% An external `p4-recipient' is not a payout beneficiary either: only an
%% explicit `ao-payment-withdraw-recipient' names where automatic payouts go.
payout_ignores_external_p4_recipient_test() ->
    Opts = payout_test_options(),
    Node = maps:get(<<"operator">>, Opts),
    External = hb_util:encode(crypto:strong_rand_bytes(32)),
    ?assertEqual({error, payout_requires_beneficiary},
        payout_intent(<<"payer">>, Node, 7, <<"request">>,
            (maps:remove(<<"ao-payment-withdraw-recipient">>, Opts))#{
                <<"p4-recipient">> => External
            })).

%% Without an external beneficiary the charge fails before any debit and
%% leaves the reservation usable: once configured, the same charge debits
%% once and pays the beneficiary once.
payout_without_external_beneficiary_fails_before_debit_test_() ->
    {timeout, 60, fun() ->
        {Opts, Payer, _Request, Charge, _Node, Mock} = payout_native_ledger_fixture(false),
        try
            Ledger = configured_ledger_path(Opts),
            Node = maps:get(<<"operator">>, Opts),
            [begin
                ?assertMatch({error, #{ <<"status">> := 500,
                    <<"body">> := <<"Unable to prepare AO payment charge intent.">> }},
                    charge(#{}, Charge, Bad)),
                ?assertEqual({ok, 50}, read_p4_ledger_balance_at(Ledger, Payer, Opts))
            end || Bad <- [
                maps:remove(<<"ao-payment-withdraw-recipient">>, Opts),
                Opts#{ <<"ao-payment-withdraw-recipient">> => Node }
            ]],
            ?assertEqual([], hb_mock_server:get_requests(Mock, payout)),
            ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"submitted">> }}},
                charge(#{}, Charge, Opts)),
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            [Captured] = hb_mock_server:get_requests(Mock, payout),
            Item = ar_bundles:deserialize(maps:get(<<"body">>, Captured)),
            ?assert(lists:member(
                {<<"Recipient">>, maps:get(<<"ao-payment-withdraw-recipient">>, Opts)},
                Item#tx.tags))
        after hb_mock_server:stop(Mock) end
    end}.
%% A payout intent bound before automatic payouts required an explicit
%% beneficiary names the node wallet. Retrying its charge must not submit it,
%% whether the beneficiary is still missing or is configured as the node.
payout_intent_for_node_wallet_is_never_submitted_test_() ->
    {timeout, 60, fun() ->
        {Opts, Payer, Request, Charge, _Node, Mock} = payout_native_ledger_fixture(false),
        try
            Ledger = configured_ledger_path(Opts),
            Node = maps:get(<<"operator">>, Opts),
            Key = request_key(Request, Opts),
            {ok, _Entry, State} = reservation_for(Payer, Key, Opts),
            {ok, LedgerCharge} = ledger_charge_request(Charge, Opts),
            {ok, Charging} = mark_reservation_charging(Payer, Node, 7, Key,
                LedgerCharge, 50, 0, State, Opts),
            Entry = #{ <<"payout-intent">> := Intent } = maps:get(Key, Charging),
            ok = store_reservations(Payer, Charging#{
                Key => Entry#{ <<"payout-intent">> => Intent#{ <<"recipient">> => Node } }
            }, Opts),
            {ok, _} = apply_ledger_charge(#{}, Ledger, LedgerCharge, Opts),
            [
                ?assertMatch({ok, #{ <<"payout">> := #{ <<"status">> := <<"pending">> }}},
                    charge(#{}, Charge, Retry))
             || Retry <- [
                    maps:remove(<<"ao-payment-withdraw-recipient">>, Opts),
                    Opts#{ <<"ao-payment-withdraw-recipient">> => Node }
                ]
            ],
            ?assertEqual({ok, 43}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
            ?assertEqual([], hb_mock_server:get_requests(Mock, payout))
        after hb_mock_server:stop(Mock) end
    end}.

%% A numeric or boolean setting is read exactly as written or refused with an
%% error naming it; nothing is silently replaced by 0 or by its default. Unset
%% settings keep their defaults, and the configurator's integer cap is exact.
malformed_numeric_and_boolean_config_is_refused_test() ->
    Bad = [1.0e12, <<"1e12">>, <<"1,000">>, <<"1_000">>, <<" 1000">>, -5],
    Readers = [
        {<<"ao-payment-reservation-amount">>, fun(O) -> reservation_amount(#{}, O) end},
        {<<"ao-payment-reservation-ttl-ms">>, fun reservation_ttl_ms/1},
        {<<"ao-payment-settlement-timeout-ms">>, fun settlement_timeout_ms/1},
        {<<"ao-payment-settlement-poll-ms">>, fun settlement_poll_ms/1}
    ],
    [?assertError({invalid_ao_payment_setting, Key, V}, Read(#{ Key => V }))
        || {Key, Read} <- Readers, V <- Bad],
    [?assertError({invalid_ao_payment_setting, Key, 0}, Read(#{ Key => 0 }))
        || {Key, Read} <- tl(Readers)],
    AutoWithdraw = <<"ao-payment-auto-withdraw">>,
    [?assertError({invalid_ao_payment_setting, AutoWithdraw, V},
        auto_withdraw_enabled(#{}, #{ AutoWithdraw => V }))
        || V <- [<<"TRUE">>, <<"yes">>, <<"on">>, 2]],
    ?assertError(
        {invalid_ao_payment_setting, <<"ao-payment-settlement-timeout-ms">>, <<"5s">>},
        ingest(#{}, #{}, #{ <<"ao-payment-settlement-timeout-ms">> => <<"5s">> })),
    Cap = <<"ao-payment-reservation-amount">>,
    ?assertEqual(10000000000, reservation_amount(#{}, #{ Cap => 10000000000 })),
    ?assertEqual(10000000000, reservation_amount(#{}, #{ Cap => <<"10000000000">> })),
    ?assertEqual(0, reservation_amount(#{}, #{ Cap => 0 })),
    ?assertEqual(0, reservation_amount(#{}, #{})),
    ?assertEqual(?DEFAULT_RESERVATION_TTL_MS, reservation_ttl_ms(#{})),
    ?assertEqual(600000,
        reservation_ttl_ms(#{ <<"ao-payment-reservation-ttl-ms">> => <<"600000">> })),
    [?assertEqual(Expected, auto_withdraw_enabled(#{}, #{ AutoWithdraw => V }))
        || {V, Expected} <- [{true, true}, {<<"true">>, true}, {1, true},
            {<<"1">>, true}, {false, false}, {<<"false">>, false}, {0, false},
            {<<"0">>, false}]],
    ?assertNot(auto_withdraw_enabled(#{}, #{})).

%% A funded payer is not quoted 0 because the cap was written "2,100": the
%% admission is refused with the setting named.
malformed_reservation_cap_refuses_admission_test() ->
    Store = hb_test_utils:test_store(hb_store_volatile, <<"ao-payment-bad-cap">>),
    hb_store:start(Store),
    Wallet = ar_wallet:new(),
    Account = hb_util:human_id(ar_wallet:to_address(Wallet)),
    Opts = #{
        store => Store,
        <<"store">> => Store,
        <<"ao-payment-ledger-path">> => <<"/~node-process@1.0/bad-cap-ledger">>,
        <<"ao-payment-reservation-amount">> => <<"2,100">>
    },
    Request = hb_message:commit(
        #{ <<"path">> => <<"/paid">> },
        #{ <<"priv-wallet">> => Wallet }
    ),
    ?assertError(
        {invalid_ao_payment_setting, <<"ao-payment-reservation-amount">>, <<"2,100">>},
        reserve_balance(#{}, Account, 5000,
            #{ <<"target">> => Account, <<"request">> => Request }, Opts)).

%% What an HTTP client sees for a malformed reservation cap through real
%% `p4@1.0' admission: the device refuses by raising, which `hb_hook' turns
%% into a `failure' (HTTP 500, `hb_http:status_code/2') whose body names the
%% setting and its malformed value. The funded payer is not coerced to a 0
%% quote and is never charged. The device's error tuple is deliberately not
%% used here: `dev_p4' masks a ledger `{error, _}' into a generic
%% "Error checking ledger balance." 500 that drops the setting name, so the
%% raise is what surfaces the named refusal past p4.
malformed_reservation_cap_http_refusal_names_the_setting_test_() ->
    {timeout, 90, fun() ->
        Cap = <<"2,100">>,
        Price = 100,
        Funds = 150,
        HBRoot = filename:dirname(filename:dirname(code:which(hb))),
        {ok, TokenScript} =
            file:read_file(filename:join([HBRoot, "scripts", "hyper-token.lua"])),
        {ok, P4Script} =
            file:read_file(filename:join([HBRoot, "scripts", "hyper-token-p4.lua"])),
        Store = hb_test_utils:test_store(hb_store_volatile, <<"bad-cap-http">>),
        hb_store:start(Store),
        HostWallet = ar_wallet:new(),
        Host = hb_util:human_id(ar_wallet:to_address(HostWallet)),
        PayerWallet = ar_wallet:new(),
        Payer = hb_util:human_id(ar_wallet:to_address(PayerWallet)),
        Name = <<"bad-cap-ledger-",
            (integer_to_binary(erlang:unique_integer([positive])))/binary>>,
        Ledger = <<"/~node-process@1.0/", Name/binary>>,
        Processor = #{
            <<"device">> => <<"p4@1.0">>,
            <<"ledger-device">> => <<"ao-payment@1.12">>,
            <<"pricing-device">> => <<"simple-pay@1.0">>
        },
        Node = hb_http_server:start_node(#{
            store => Store, <<"store">> => Store,
            priv_wallet => HostWallet, <<"priv-wallet">> => HostWallet,
            <<"port">> => 0,
            <<"operator">> => Host, <<"p4-recipient">> => Host,
            <<"ao-payment-token">> => hb_util:encode(crypto:strong_rand_bytes(32)),
            <<"ao-payment-deposit-address">> => Host,
            <<"ao-payment-ledger-path">> => Ledger,
            <<"ao-payment-reservation-amount">> => Cap,
            <<"ao-payment-auto-withdraw">> => false,
            <<"on">> => #{ <<"request">> => Processor, <<"response">> => Processor },
            <<"router-opts">> => #{ <<"offered">> => [
                #{ <<"template">> => <<"//greeting">>, <<"price">> => Price }
            ]},
            <<"p4-non-chargable-routes">> => [
                #{ <<"template">> => <<"/~node-process@1.0/*">> },
                #{ <<"template">> => <<"/~ao-payment@1.12/*">> },
                #{ <<"template">> => <<"/~p4@1.0/balance">> }
            ],
            <<"node-processes">> => #{ Name => #{
                <<"device">> => <<"process@1.0">>,
                <<"execution-device">> => <<"lua@5.3a">>,
                <<"scheduler-device">> => <<"scheduler@1.0">>,
                <<"module">> => [
                    #{ <<"content-type">> => <<"text/x-lua">>,
                        <<"name">> => <<"token.lua">>, <<"body">> => TokenScript },
                    #{ <<"content-type">> => <<"text/x-lua">>,
                        <<"name">> => <<"p4.lua">>, <<"body">> => P4Script }
                ],
                <<"balance">> => #{ Payer => Funds },
                <<"admin">> => Host
            }}
        }),
        Opts = hb_http_server:get_opts(),
        Request = hb_message:commit(
            #{ <<"path">> => <<"//greeting">>, <<"greeting">> => <<"Hello, world!">> },
            #{ <<"priv-wallet">> => PayerWallet }
        ),
        Contains = fun(Needle, Hay) ->
            binary:match(Hay, Needle) =/= nomatch
        end,
        % The client sees a fail-closed `failure' (HTTP 500, by
        % `hb_http:status_code(failure, _)') that names the setting and its
        % malformed value, not a coerced 0 quote.
        Result = hb_http:get(Node, Request, #{}),
        ?assertMatch({failure, B} when is_binary(B), Result),
        {failure, Body} = Result,
        ?assert(Contains(<<"invalid_ao_payment_setting">>, Body)),
        ?assert(Contains(<<"ao-payment-reservation-amount">>, Body)),
        ?assert(Contains(<<"2,100">>, Body)),
        ?assertEqual(500, hb_http:status_code(failure, Opts)),
        % The malformed cap never admitted or charged the payer.
        ?assertEqual({ok, Funds}, read_p4_ledger_balance_at(Ledger, Payer, Opts))
    end}.
%%% Deferred settlement tests (ao-payment-settle-interval-ms > 0).

%% A node in deferred mode. The interval is long and the settler is marked as
%% started, so no cron@1.0 worker runs: each test calls settle/3 itself.
deferred_test_node(Balance, Cap) ->
    Node = deferred_test_node_unbooted(Balance, Cap),
    #{ route := Route } = Node,
    ets:insert(deferred_table(), {{booted, Route}, now_ms()}),
    Node.

deferred_test_node_unbooted(Balance, Cap) ->
    Node = p4_ledger_node(
        Balance, Cap, #{ <<"ao-payment-settle-interval-ms">> => 3600000 }
    ),
    #{ ledger := Ledger } = Node,
    Node#{ route => normalize_route(Ledger) }.

deferred_request(PayerWallet, N) ->
    hb_message:commit(
        #{ <<"path">> => <<"/paid">>, <<"nonce">> => N },
        #{ <<"priv-wallet">> => PayerWallet }
    ).

deferred_hold_fun(Payer, Opts) ->
    fun(Request) ->
        balance(#{}, #{ <<"target">> => Payer, <<"request">> => Request }, Opts)
    end.

%% Admission from its own process, as each request is handled by its own
%% process on a node. The process stays alive (its request is in flight)
%% until it is sent `done'.
deferred_holder(Hold, Request) ->
    Self = self(),
    Pid = spawn(fun() ->
        Self ! {held, self(), Hold(Request)},
        receive done -> ok end
    end),
    receive {held, Pid, Res} -> {Res, Pid} after 30000 -> {timeout, Pid} end.

deferred_charge_fun(Payer, Host, Opts) ->
    fun(Request, Quantity) ->
        charge(#{}, hb_message:commit(
            #{ <<"account">> => Payer, <<"recipient">> => Host,
                <<"quantity">> => Quantity, <<"request">> => Request },
            Opts
        ), Opts)
    end.

%% Settle as the node's cron does, without the half-interval spacing.
deferred_settle(Opts) ->
    Route = normalize_route(configured_ledger_path(Opts)),
    ets:delete(deferred_table(), {last_settle, Route}),
    {ok, Res} = settle(#{}, #{ <<"settle-authority">> => settle_authority(Opts) }, Opts),
    Res.

%% Admission stays inside the credit window: cached balance minus unsettled
%% charges minus live holds. Nothing reaches the ledger before settle.
deferred_admission_within_credit_window_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := W } = deferred_test_node(100, 10),
        Hold = deferred_hold_fun(Payer, Opts),
        Charge = deferred_charge_fun(Payer, Host, Opts),
        R = [deferred_request(W, N) || N <- lists:seq(1, 12)],
        ?assertEqual({ok, 10}, Hold(lists:nth(1, R))),
        ?assertMatch({ok, #{ <<"status">> := <<"accrued">> }}, Charge(lists:nth(1, R), 10)),
        %% The same request charged again is not counted twice.
        ?assertMatch(
            {ok, #{ <<"status">> := <<"already-charged">> }},
            Charge(lists:nth(1, R), 10)
        ),
        ?assertEqual({ok, 100}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        %% 90 left: nine holds of 10 fit, the tenth does not.
        Held = [deferred_holder(Hold, Req) || Req <- lists:sublist(R, 2, 10)],
        ?assertEqual(lists:duplicate(9, {ok, 10}) ++ [{ok, 0}], [H || {H, _} <- Held]),
        %% The public balance read shows what is left after holds and charges.
        ?assertEqual(
            {ok, 0},
            balance(#{}, #{ <<"request">> => #{ <<"target">> => Payer } }, Opts)
        ),
        ?assertEqual({ok, 100}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        %% Requests that end without a charge free their holds once their
        %% process is gone, before the next refusal.
        [begin Pid ! done end || {_, Pid} <- Held],
        timer:sleep(100),
        ?assertEqual({ok, 10}, Hold(lists:nth(12, R)))
    end}.

%% Settle turns every unsettled charge of a payer into one ledger charge.
deferred_settle_batches_one_charge_per_payer_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := W } = deferred_test_node(1000, 10),
        Hold = deferred_hold_fun(Payer, Opts),
        Charge = deferred_charge_fun(Payer, Host, Opts),
        Quantities = [7, 10, 3, 12, 10],
        lists:foreach(
            fun({N, Q}) ->
                Req = deferred_request(W, N),
                {ok, 10} = Hold(Req),
                {ok, _} = Charge(Req, Q)
            end,
            lists:zip(lists:seq(1, length(Quantities)), Quantities)
        ),
        Res = deferred_settle(Opts),
        ?assertMatch(
            #{ <<"new-batches">> := 1, <<"pushed">> := 1, <<"kept">> := 0 },
            Res
        ),
        ?assertEqual(42, maps:get(<<"pushed-quantity">>, Res)),
        ?assertEqual({ok, 958}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual({ok, 42}, read_p4_ledger_balance_at(Ledger, Host, Opts)),
        %% Nothing new: nothing is pushed.
        ?assertMatch(#{ <<"new-batches">> := 0, <<"pushed">> := 0 }, deferred_settle(Opts)),
        ?assertEqual({ok, 958}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        %% The cache now holds the settled balance and nothing is unsettled.
        ?assertEqual(
            {ok, 958},
            balance(#{}, #{ <<"request">> => #{ <<"target">> => Payer } }, Opts)
        )
    end}.

%% A batch stored before a crash is pushed after restart. If the crash came
%% after the push but before the outbox was updated, the same signed message
%% is pushed again and the ledger counts it once.
deferred_crash_between_store_and_push_replays_once_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            route := Route } = deferred_test_node(100, 10),
        Batch0 = #{
            <<"batch">> => 1, <<"account">> => Payer,
            <<"recipient">> => Host, <<"quantity">> => 30
        },
        Batch = Batch0#{ <<"message">> => batch_message(Batch0, Opts) },
        Outbox = #{ <<"seq">> => 1, <<"batches">> => [Batch] },
        %% Crash after the outbox write, before the push.
        ok = deferred_outbox_write(Route, Outbox, Opts),
        ?assertEqual({ok, 100}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertMatch(#{ <<"pushed">> := 1, <<"pushed-quantity">> := 30 }, deferred_settle(Opts)),
        ?assertEqual({ok, 70}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual({ok, #{ <<"seq">> => 1, <<"batches">> => [] }},
            deferred_outbox_read(Route, Opts)),
        %% Crash after the push, before the outbox update: the same message
        %% is still stored and is pushed again.
        ok = deferred_outbox_write(Route, Outbox, Opts),
        ?assertMatch(#{ <<"pushed">> := 1 }, deferred_settle(Opts)),
        ?assertEqual({ok, 70}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual({ok, 30}, read_p4_ledger_balance_at(Ledger, Host, Opts)),
        %% A new batch with the same quantity is a different message and counts.
        Batch2 = Batch0#{ <<"batch">> => 2 },
        ok = deferred_outbox_write(
            Route,
            #{ <<"seq">> => 2,
                <<"batches">> => [Batch2#{ <<"message">> => batch_message(Batch2, Opts) }] },
            Opts
        ),
        ?assertMatch(#{ <<"pushed">> := 1 }, deferred_settle(Opts)),
        ?assertEqual({ok, 40}, read_p4_ledger_balance_at(Ledger, Payer, Opts))
    end}.

%% A payer that runs dry partway through a window is refused at admission;
%% legs already admitted are charged in full, including any price above
%% their hold, and the ledger debit equals the charges.
deferred_payer_runs_dry_mid_window_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := W } = deferred_test_node(100, 40),
        Hold = deferred_hold_fun(Payer, Opts),
        Charge = deferred_charge_fun(Payer, Host, Opts),
        [R1, R2, R3, R4] = [deferred_request(W, N) || N <- lists:seq(1, 4)],
        {{ok, 40}, P1} = deferred_holder(Hold, R1),
        {{ok, 40}, P2} = deferred_holder(Hold, R2),
        %% 20 left, below the 40 reservation: no hold, p4 refuses.
        {{ok, 20}, P3} = deferred_holder(Hold, R3),
        ?assertMatch({ok, _}, Charge(R1, 45)),
        ?assertMatch({ok, _}, Charge(R2, 40)),
        ?assertEqual({ok, 15}, Hold(R4)),
        [P ! done || P <- [P1, P2, P3]],
        ?assertMatch(#{ <<"pushed-quantity">> := 85 }, deferred_settle(Opts)),
        ?assertEqual({ok, 15}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual({ok, 85}, read_p4_ledger_balance_at(Ledger, Host, Opts))
    end}.

%% A top-up is visible on the next admission after `ingest' forgets cached
%% balances, and a read that started before the top-up is never used after it.
deferred_topup_generation_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := W, route := Route } = deferred_test_node(10, 10),
        Hold = deferred_hold_fun(Payer, Opts),
        Charge = deferred_charge_fun(Payer, Host, Opts),
        [R1, R2, R3, R4] = [deferred_request(W, N) || N <- lists:seq(1, 4)],
        ?assertEqual({ok, 10}, Hold(R1)),
        ?assertMatch({ok, _}, Charge(R1, 10)),
        ?assertMatch(#{ <<"pushed">> := 1 }, deferred_settle(Opts)),
        ?assertEqual({ok, 0}, Hold(R2)),
        %% Top-up outside the cache: the host sends the payer 10 on the ledger.
        {ok, LedgerID} = configured_payment_ledger(configured_ledger_path(Opts), Opts),
        Transfer = hb_message:commit(
            #{ <<"target">> => LedgerID, <<"path">> => <<"transfer">>,
                <<"recipient">> => Payer, <<"quantity">> => 10 },
            wallet_opts(Opts)
        ),
        {ok, _} = apply_ledger_charge(#{}, Ledger, Transfer, Opts),
        ?assertEqual({ok, 10}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        %% The cache still says 0 until it is told.
        ?assertEqual({ok, 0}, Hold(R3)),
        %% A value read before the top-up and written after it is ignored.
        Stale = deferred_counter(balance_generation),
        deferred_forget_balances(),
        ets:insert(deferred_table(), {{balance, Route, Payer}, {0, Stale}}),
        ?assertEqual({ok, 10}, Hold(R4))
    end}.

%% Two settles at once push each batch once.
deferred_overlapping_settles_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := W } = deferred_test_node(1000, 10),
        Hold = deferred_hold_fun(Payer, Opts),
        Charge = deferred_charge_fun(Payer, Host, Opts),
        lists:foreach(
            fun(N) ->
                Req = deferred_request(W, N),
                {ok, 10} = Hold(Req),
                {ok, _} = Charge(Req, 5)
            end,
            lists:seq(1, 6)
        ),
        Self = self(),
        Route = normalize_route(Ledger),
        ets:delete(deferred_table(), {last_settle, Route}),
        Auth = #{ <<"settle-authority">> => settle_authority(Opts) },
        [spawn(fun() -> Self ! {settled, settle(#{}, Auth, Opts)} end) || _ <- [1, 2, 3]],
        Results = [receive {settled, {ok, R}} -> R after 60000 -> timeout end || _ <- [1, 2, 3]],
        Pushed = lists:sum([maps:get(<<"pushed">>, R, 0) || R <- Results]),
        ?assertEqual(1, Pushed),
        ?assertEqual(2, length([R || #{ <<"status">> := S } = R <- Results,
            S =:= <<"busy">> orelse S =:= <<"too-soon">>])),
        ?assertMatch(#{ <<"pushed">> := 0 }, deferred_settle(Opts)),
        ?assertEqual({ok, 970}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual({ok, 30}, read_p4_ledger_balance_at(Ledger, Host, Opts))
    end}.

%% Without the option, charges settle on the ledger as in 1.12 and settle/3
%% is off.
deferred_option_unset_keeps_synchronous_charges_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := W } = p4_ledger_node(100, 10, #{}),
        Route = normalize_route(Ledger),
        Hold = deferred_hold_fun(Payer, Opts),
        Charge = deferred_charge_fun(Payer, Host, Opts),
        Req = deferred_request(W, 1),
        ?assertEqual({ok, 10}, Hold(Req)),
        {ok, Charged} = Charge(Req, 10),
        ?assertNotEqual(<<"accrued">>, maps:get(<<"status">>, Charged, undefined)),
        ?assertEqual({ok, 90}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertMatch({error, #{ <<"status">> := 404 }}, settle(#{}, #{}, Opts)),
        ?assertEqual(
            [],
            case ets:whereis(?DEFERRED_TABLE) of
                undefined -> [];
                _ -> ets:select(?DEFERRED_TABLE, [{{{'_', Route, '_'}, '_'}, [], ['$_']},
                        {{{'_', Route, '_', '_'}, '_'}, [], ['$_']}])
            end
        )
    end}.

%% Only the node may settle, and at most once per half interval.
deferred_settle_authority_and_spacing_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, route := Route } = deferred_test_node(100, 10),
        ?assertMatch({error, #{ <<"status">> := 403 }}, settle(#{}, #{}, Opts)),
        Stranger = hb_message:commit(#{ <<"ao-payment">> => <<"settle">> },
            #{ <<"priv-wallet">> => ar_wallet:new() }),
        ?assertMatch({error, #{ <<"status">> := 403 }},
            settle(#{}, #{ <<"settle-authority">> => Stranger }, Opts)),
        ?assertMatch({error, #{ <<"status">> := 403 }},
            settle(#{}, hb_message:commit(#{ <<"path">> => <<"settle">> },
                #{ <<"priv-wallet">> => ar_wallet:new() }), Opts)),
        %% The operator may settle with a request it signs.
        ?assertMatch({ok, #{ <<"status">> := <<"settled">> }},
            settle(#{}, hb_message:commit(#{ <<"path">> => <<"settle">> }, Opts), Opts)),
        ets:delete(deferred_table(), {last_settle, Route}),
        %% The operator's token survives the request's HTTP encoding, as the
        %% drain helper sends it.
        Wire = hb_message:convert(
            #{ <<"path">> => <<"settle">>, <<"settle-authority">> => settle_authority(Opts) },
            <<"httpsig@1.0">>, Opts),
        Decoded = hb_message:convert(Wire, <<"structured@1.0">>, <<"httpsig@1.0">>, Opts),
        ?assertMatch({ok, #{ <<"status">> := <<"settled">> }}, settle(#{}, Decoded, Opts)),
        ets:delete(deferred_table(), {last_settle, Route}),
        ?assertMatch(#{ <<"status">> := <<"settled">> }, deferred_settle(Opts)),
        Auth = #{ <<"settle-authority">> => settle_authority(Opts) },
        ?assertMatch({ok, #{ <<"status">> := <<"too-soon">> }}, settle(#{}, Auth, Opts)),
        %% Half an interval later it runs again.
        ets:insert(deferred_table(), {{last_settle, Route}, now_ms() - 1800001}),
        ?assertMatch({ok, #{ <<"status">> := <<"settled">> }}, settle(#{}, Auth, Opts))
    end}.

%% The ledger takes the push but does not apply the charge: the batch is kept
%% (refused), its credit stays held and it is not pushed again. A refused batch
%% does not block the payer's later batches.
deferred_unconfirmed_batch_is_kept_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := W, route := Route } = deferred_test_node(100, 10),
        {ok, LedgerID} = configured_payment_ledger(configured_ledger_path(Opts), Opts),
        %% A charge the ledger refuses: not signed by its admin.
        Bad = hb_message:commit(
            #{ <<"target">> => LedgerID, <<"path">> => <<"charge">>,
                <<"account">> => Payer, <<"recipient">> => Host,
                <<"quantity">> => 30, <<"batch">> => 1 },
            #{ <<"priv-wallet">> => ar_wallet:new() }
        ),
        Batch = #{ <<"batch">> => 1, <<"account">> => Payer, <<"recipient">> => Host,
            <<"quantity">> => 30, <<"message">> => Bad },
        ok = deferred_outbox_write(Route, #{ <<"seq">> => 1, <<"batches">> => [Batch] }, Opts),
        deferred_add({inflight, Route, Payer}, 30),
        R1 = deferred_settle(Opts),
        ?assertMatch(#{ <<"pushed">> := 0, <<"kept">> := 1 }, R1),
        ?assertEqual({ok, 100}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        {ok, #{ <<"batches">> := [Kept] }} = deferred_outbox_read(Route, Opts),
        ?assertEqual(<<"refused">>, maps:get(<<"status">>, Kept)),
        %% Credit stays held: 100 - 30 in flight.
        Hold = deferred_hold_fun(Payer, Opts),
        Charge = deferred_charge_fun(Payer, Host, Opts),
        Req = deferred_request(W, 1),
        ?assertEqual({ok, 10}, Hold(Req)),
        ?assertEqual(
            {ok, 60},
            balance(#{}, #{ <<"request">> => #{ <<"target">> => Payer } }, Opts)
        ),
        {ok, _} = Charge(Req, 10),
        SlotBefore = ledger_current_slot(Ledger, Opts),
        R2 = deferred_settle(Opts),
        ?assertMatch(#{ <<"new-batches">> := 1, <<"pushed">> := 1,
            <<"pushed-quantity">> := 10, <<"refused">> := 1 }, R2),
        %% One new slot: the new batch. The refused batch was not pushed again.
        ?assertEqual(SlotBefore + 1, ledger_current_slot(Ledger, Opts)),
        ?assertEqual(0, deferred_counter({pending_total, Route, Payer})),
        ?assertEqual({ok, 90}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual(30, deferred_counter({inflight, Route, Payer}))
    end}.

%% A batch that cannot be signed is never stored; its charges stay pending.
%% Without the ledger's current slot no batch is cut.
deferred_unsigned_or_unslotted_batch_stays_pending_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := W, route := Route } = deferred_test_node(100, 10),
        Hold = deferred_hold_fun(Payer, Opts),
        Charge = deferred_charge_fun(Payer, Host, Opts),
        Req = deferred_request(W, 1),
        {ok, 10} = Hold(Req),
        {ok, _} = Charge(Req, 10),
        put(ao_payment_batch_sign_fault, true),
        R1 = deferred_settle(Opts),
        erase(ao_payment_batch_sign_fault),
        ?assertMatch(#{ <<"new-batches">> := 0, <<"pushed">> := 0 }, R1),
        ?assertEqual({ok, #{ <<"seq">> => 0, <<"batches">> => [] }}, deferred_outbox_read(Route, Opts)),
        ?assertEqual(10, deferred_counter({pending_total, Route, Payer})),
        put(ao_payment_slot_fault, true),
        R2 = deferred_settle(Opts),
        erase(ao_payment_slot_fault),
        ?assertMatch(#{ <<"new-batches">> := 0 }, R2),
        ?assertEqual(10, deferred_counter({pending_total, Route, Payer})),
        ?assertMatch(#{ <<"new-batches">> := 1, <<"pushed-quantity">> := 10 }, deferred_settle(Opts)),
        ?assertEqual({ok, 90}, read_p4_ledger_balance_at(Ledger, Payer, Opts))
    end}.

%% A failed outbox write loses no charge and moves nothing in flight.
deferred_failed_outbox_write_keeps_charges_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, ledger := Ledger, host := Host, payer := Payer,
            payer_wallet := W, route := Route } = deferred_test_node(100, 10),
        Hold = deferred_hold_fun(Payer, Opts),
        Charge = deferred_charge_fun(Payer, Host, Opts),
        Req = deferred_request(W, 1),
        {ok, 10} = Hold(Req),
        {ok, _} = Charge(Req, 10),
        put(ao_payment_outbox_write_fault, true),
        ets:delete(deferred_table(), {last_settle, Route}),
        Failed = settle(#{}, #{ <<"settle-authority">> => settle_authority(Opts) }, Opts),
        erase(ao_payment_outbox_write_fault),
        ?assertMatch({error, #{ <<"status">> := 500 }}, Failed),
        ?assertEqual(10, deferred_counter({pending_total, Route, Payer})),
        ?assertEqual(0, deferred_counter({inflight, Route, Payer})),
        ?assertMatch(#{ <<"pushed-quantity">> := 10 }, deferred_settle(Opts)),
        ?assertEqual({ok, 90}, read_p4_ledger_balance_at(Ledger, Payer, Opts)),
        ?assertEqual(0, deferred_counter({inflight, Route, Payer}))
    end}.

%% Boot reloads stored batches as unsettled; the on.start hook boots once the
%% server serves; an admission re-registers a cron that has gone quiet.
deferred_boot_and_watchdog_test_() ->
    {timeout, 90, fun() ->
        #{ opts := Opts, host := Host, payer := Payer, payer_wallet := W,
            route := Route, ledger := Ledger } = deferred_test_node_unbooted(100, 10),
        B0 = #{ <<"batch">> => 1, <<"account">> => Payer, <<"recipient">> => Host,
            <<"quantity">> => 25 },
        ok = deferred_outbox_write(Route,
            #{ <<"seq">> => 1, <<"batches">> => [B0#{ <<"message">> => batch_message(B0, Opts) }] },
            Opts),
        ok = deferred_boot(Ledger, Opts, false),
        ?assertEqual(25, deferred_counter({inflight, Route, Payer})),
        ok = deferred_boot(Ledger, Opts, false),
        ?assertEqual(25, deferred_counter({inflight, Route, Payer})),
        ?assertEqual(
            {ok, 75},
            balance(#{}, #{ <<"request">> => #{ <<"target">> => Payer } }, Opts)
        ),
        %% Watchdog: no settle and no registration for over 3 intervals.
        Old = now_ms() - 3 * 3600000 - 1000,
        ets:insert(deferred_table(), {{last_settle, Route}, Old}),
        ets:insert(deferred_table(), {{cron_registered, Route}, Old}),
        {ok, 10} = (deferred_hold_fun(Payer, Opts))(deferred_request(W, 1)),
        ?assert(deferred_time({cron_registered, Route}) > Old + 1000),
        %% The on.start hook on a second node boots it once it serves.
        #{ opts := Opts2, route := Route2 } = deferred_test_node_unbooted(100, 10),
        %% Called from a running server (as from the wire): body ignored.
        ?assertMatch({ok, #{ <<"body">> := _ }}, start(#{}, #{ <<"body">> => Opts2 }, Opts2)),
        timer:sleep(500),
        ?assertNot(ets:member(deferred_table(), {booted, Route2})),
        %% Called as the kernel's start hook (no server yet).
        StartOpts = maps:without([http_server, <<"http-server">>, <<"http_server">>], Opts2),
        ?assertMatch({ok, #{ <<"body">> := _ }}, start(#{}, #{ <<"body">> => Opts2 }, StartOpts)),
        Booted = fun Wait(0) -> false;
                     Wait(N) ->
                        case ets:member(deferred_table(), {booted, Route2}) of
                            true -> true;
                            false -> timer:sleep(100), Wait(N - 1)
                        end
                 end,
        ?assert(Booted(100)),
        ?assert(deferred_time({cron_registered, Route2}) > 0)
    end}.

-endif.
