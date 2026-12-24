"""
Standalone 3-Hour Delayed Retry Dialer for "No Answer" Calls (Plivo + Cloudflare)
================================================================================
Reads an existing auto-caller Excel workbook and re-dials rows whose `Call Status`
is "No Answer" once at least `--delay-hours` (default: 3.0 hours) have elapsed since
their previous `Call End Time` (or `Call Start Time`).

Does NOT modify `auto_caller_dynamic_plivo_kannada_UAT.py` or
`auto_caller_dynamic_plivo_UAT.py` — imports the chosen language module
and reuses its verified Plivo WebSocket app, Sarvam TTS cache/prewarm, STT,
conversation brain, CPS dial pacer, Cloudflare Quick Tunnel, and atomic Excel save.

NOTE: Avoid running this against the exact same `.xlsx` file at the exact same
moment as another writer process (`--excel --plivo`) to prevent Excel write races.

Examples:
  # Preview eligible rows right now without dialing (Kannada default)
  py retry_no_answer_plivo.py --dry-run

  # Retry today's Kannada No Answer rows that are >= 3 hours old, then watch for more
  py retry_no_answer_plivo.py --today-only

  # One-shot pass over all Hindi No Answer rows >= 3 hours old
  py retry_no_answer_plivo.py --lang hindi --once
"""

import argparse
import os
import shutil
import sys
import threading
import time
import uuid
import zipfile
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait as futures_wait
from datetime import datetime, timedelta

import openpyxl
import uvicorn

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if _SCRIPT_DIR not in sys.path:
    sys.path.insert(0, _SCRIPT_DIR)

DEFAULT_DELAY_HOURS = 3.0
DEFAULT_MAX_RETRIES = 1
DEFAULT_RETRY_PORT = 8001
DEFAULT_POLL_SECONDS = 60


def _load_caller_module(lang):
    if lang == "hindi":
        import auto_caller_dynamic_plivo_UAT as mod
    elif lang == "kannada":
        import auto_caller_dynamic_plivo_kannada_UAT as mod
    else:
        raise SystemExit(f"Unsupported --lang {lang!r} (expected 'kannada' or 'hindi').")
    return mod


def _parse_cell_datetime(val):
    if val is None or isinstance(val, bool):
        return None
    if isinstance(val, datetime):
        return val
    if isinstance(val, (int, float)):
        try:
            from openpyxl.utils.datetime import from_excel
            dt = from_excel(val)
            if isinstance(dt, datetime):
                return dt
        except Exception:
            return None
    s = str(val).strip()
    if not s:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f",
                "%Y-%m-%dT%H:%M:%S", "%d-%m-%Y %H:%M:%S", "%d/%m/%Y %H:%M:%S"):
        try:
            return datetime.strptime(s[:26], fmt)
        except ValueError:
            continue
    return None


def _parse_int_cell(val, default=0):
    if val is None or isinstance(val, bool):
        return default
    if isinstance(val, (int, float)):
        return int(val)
    s = str(val).strip()
    if not s:
        return default
    try:
        return int(float(s))
    except ValueError:
        return default


def _parse_since_date(since_str):
    if not since_str:
        return None
    try:
        return datetime.strptime(since_str.strip(), "%Y-%m-%d").date()
    except ValueError as e:
        raise SystemExit(f"Invalid --since {since_str!r} (expected YYYY-MM-DD): {e}")


def _scan_retry_candidates(
    mod,
    excel_path,
    delay_hours=DEFAULT_DELAY_HOURS,
    max_retries=DEFAULT_MAX_RETRIES,
    since_date=None,
    today_only=False,
    include_missing_ts=True,
    start_row=2,
    order="oldest",
    session_dialed_numbers=None,
):
    """Inspect `excel_path` under _EXCEL_LOCK and classify No Answer rows cleanly."""
    now = datetime.now()
    cooldown = timedelta(hours=float(delay_hours))
    today_d = now.date()
    session_dialed_numbers = session_dialed_numbers or set()

    with mod._EXCEL_LOCK:
        wb = openpyxl.load_workbook(excel_path, read_only=True, data_only=True)
        try:
            ws = mod._get_customer_sheet(wb)
            rows_iter = ws.iter_rows(min_row=1, values_only=True)
            header_row = next(rows_iter, None)
            if not header_row:
                raise SystemExit(f"{excel_path} has an empty header row.")

            headers = {str(c).strip().lower(): i for i, c in enumerate(header_row) if c is not None}
            for req in ("customer name", "mobile number", "call status"):
                if req not in headers:
                    raise SystemExit(f"{excel_path} is missing required column {req!r}.")

            name_i = headers["customer name"]
            mob_i = headers["mobile number"]
            st_i = headers["call status"]
            start_i = headers.get("call start time", 3)
            end_i = headers.get("call end time", 4)
            retry_i = headers.get("retry count")

            # Block phone numbers already Completed, Calling, Duplicate Skipped, or maxed out
            blocked_numbers = set(session_dialed_numbers)
            eligible = []
            cooldown_waiting = []
            stats = {
                "total_no_answer": 0,
                "maxed_out": 0,
                "filtered_out": 0,
                "missing_ts": 0,
                "eligible": 0,
                "waiting_cooldown": 0,
                "by_date": {},
            }

            for r_idx, row_vals in enumerate(rows_iter, start=2):
                if not row_vals or mob_i >= len(row_vals):
                    continue
                mob_val = row_vals[mob_i]
                if mob_val is None or not str(mob_val).strip():
                    continue

                st_val = row_vals[st_i] if st_i < len(row_vals) else None
                st_norm = str(st_val or "").strip().lower()
                retries = _parse_int_cell(row_vals[retry_i], 0) if (retry_i is not None and retry_i < len(row_vals)) else 0

                is_terminal_block = st_norm in ("completed", "calling", "duplicate skipped") or (
                    st_norm == "no answer" and retries >= max_retries
                )
                if is_terminal_block:
                    c10 = mod._clean_phone_number(mob_val)
                    if c10:
                        blocked_numbers.add(c10)
                    try:
                        blocked_numbers.add(mod._normalize_plivo_number(mob_val))
                    except ValueError:
                        pass
                    if st_norm == "no answer" and retries >= max_retries:
                        stats["total_no_answer"] += 1
                        stats["maxed_out"] += 1
                    continue

                if st_norm != "no answer":
                    continue

                stats["total_no_answer"] += 1
                if r_idx < start_row:
                    stats["filtered_out"] += 1
                    continue

                end_dt = _parse_cell_datetime(row_vals[end_i] if end_i < len(row_vals) else None)
                start_dt = _parse_cell_datetime(row_vals[start_i] if start_i < len(row_vals) else None)
                last_dt = end_dt or start_dt

                day_key = last_dt.strftime("%Y-%m-%d") if last_dt else "(no timestamp)"
                stats["by_date"][day_key] = stats["by_date"].get(day_key, 0) + 1

                if today_only and (last_dt is None or last_dt.date() != today_d):
                    stats["filtered_out"] += 1
                    continue
                if since_date is not None and (last_dt is None or last_dt.date() < since_date):
                    stats["filtered_out"] += 1
                    continue

                cname = mod._normalize_customer_name(row_vals[name_i] if name_i < len(row_vals) else "")

                if last_dt is None:
                    stats["missing_ts"] += 1
                    if include_missing_ts:
                        eligible.append((datetime.min, r_idx, cname, mob_val, retries))
                        stats["eligible"] += 1
                    else:
                        stats["filtered_out"] += 1
                    continue

                elapsed = now - last_dt
                if elapsed >= cooldown:
                    eligible.append((last_dt, r_idx, cname, mob_val, retries))
                    stats["eligible"] += 1
                else:
                    unlock_dt = last_dt + cooldown
                    cooldown_waiting.append((unlock_dt, r_idx, last_dt))
                    stats["waiting_cooldown"] += 1
        finally:
            wb.close()

    if order == "newest":
        eligible.sort(key=lambda x: (x[0], x[1]), reverse=True)
    elif order == "row":
        eligible.sort(key=lambda x: x[1])
    else:
        eligible.sort(key=lambda x: (x[0], x[1]))

    cooldown_waiting.sort(key=lambda x: (x[0], x[1]))
    return eligible, cooldown_waiting, blocked_numbers, stats


def _ensure_retry_headers(ws):
    headers = {str(c.value).strip(): c.column for c in ws[1] if c.value}
    if "Retry Count" not in headers:
        col_idx = ws.max_column + 1
        ws.cell(1, col_idx).value = "Retry Count"
        headers["Retry Count"] = col_idx
    if "Last Retry Time" not in headers:
        col_idx = ws.max_column + 1
        ws.cell(1, col_idx).value = "Last Retry Time"
        headers["Last Retry Time"] = col_idx
    return headers


def _retry_update_row(
    mod,
    excel_path,
    row_number,
    status=None,
    start_time=None,
    end_time=None,
    duration=None,
    call_log=None,
    remark=None,
    increment_retry=False,
):
    """Thread-safe atomic workbook update preserving retry count & existing schema."""
    with mod._EXCEL_LOCK:
        try:
            wb = openpyxl.load_workbook(excel_path)
            ws = mod._get_customer_sheet(wb)
            headers = _ensure_retry_headers(ws)

            if status is not None and "Call Status" in headers:
                ws.cell(row_number, headers["Call Status"]).value = status
            if start_time is not None and "Call Start Time" in headers:
                c = ws.cell(row_number, headers["Call Start Time"])
                c.value = start_time
                c.number_format = "yyyy-mm-dd h:mm:ss"
            if end_time is not None and "Call End Time" in headers:
                c = ws.cell(row_number, headers["Call End Time"])
                c.value = end_time
                c.number_format = "yyyy-mm-dd h:mm:ss"
            if duration is not None and "Call Duration (Sec)" in headers:
                ws.cell(row_number, headers["Call Duration (Sec)"]).value = max(0, int(duration))

            if call_log is not None:
                mod._apply_call_log_to_row(ws, headers, row_number, call_log)
            elif remark and "Remarks" in headers:
                ws.cell(row_number, headers["Remarks"]).value = mod._excel_safe_str(remark)

            if increment_retry and "Retry Count" in headers:
                cur_r = _parse_int_cell(ws.cell(row_number, headers["Retry Count"]).value, 0)
                ws.cell(row_number, headers["Retry Count"]).value = cur_r + 1
            if (start_time is not None or increment_retry) and "Last Retry Time" in headers:
                lt_cell = ws.cell(row_number, headers["Last Retry Time"])
                lt_cell.value = end_time or start_time or datetime.now()
                lt_cell.number_format = "yyyy-mm-dd h:mm:ss"

            mod._safe_save_workbook(wb, excel_path)
            with mod._EXCEL_DASH_CACHE_LOCK:
                mod._excel_dash_cache["last_check"] = 0.0
            return True
        except Exception as e:
            with mod._CONSOLE_LOCK:
                print(f"  [retry-excel] ERROR saving row {row_number} ({type(e).__name__}: {e}) — backed up to failed_excel_updates.jsonl.")
            mod._record_failed_excel_update(excel_path, {
                "timestamp": datetime.now().isoformat(),
                "row": row_number,
                "status": status,
                "start_time": start_time,
                "end_time": end_time,
                "duration": duration,
                "remark": remark,
                "call_log": call_log,
                "increment_retry": increment_retry,
                "error": str(e),
            })
            return False


def _print_scan_summary(excel_path, lang, delay_hours, max_retries, stats, cooldown_waiting, eligible):
    print(f"\n[retry] Language engine : {lang.title()}")
    print(f"[retry] Excel workbook  : {excel_path}")
    print(f"[retry] Cooldown window : >= {delay_hours:g} hour(s) since last attempt | Max retries: {max_retries}")
    print(f"[retry] No Answer rows  : total={stats['total_no_answer']} | eligible_now={stats['eligible']} "
          f"| waiting_cooldown={stats['waiting_cooldown']} | already_retried={stats['maxed_out']} "
          f"| filtered_out={stats['filtered_out']} (missing_ts={stats['missing_ts']})")
    if stats["by_date"]:
        ordered_days = ", ".join(f"{k}: {v}" for k, v in sorted(stats["by_date"].items()))
        print(f"[retry] By previous attempt date: {ordered_days}")
    if cooldown_waiting:
        earliest_unlock, next_row, prev_dt = cooldown_waiting[0]
        wait_min = max(0.0, (earliest_unlock - datetime.now()).total_seconds() / 60.0)
        print(f"[retry] Next cooldown unlock: row {next_row} (called {prev_dt.strftime('%Y-%m-%d %H:%M')}) "
              f"becomes eligible at {earliest_unlock.strftime('%H:%M:%S')} (~{wait_min:.1f} min).")
    if eligible:
        preview_n = min(10, len(eligible))
        print(f"[retry] First {preview_n} eligible row(s) to call:")
        for last_dt, r_idx, cname, mob, ret in eligible[:preview_n]:
            ts_str = last_dt.strftime("%Y-%m-%d %H:%M") if last_dt != datetime.min else "no-timestamp"
            print(f"    row {r_idx}: {cname} — {mob} (last={ts_str}, retries={ret})")
        if len(eligible) > preview_n:
            print(f"    ... and {len(eligible) - preview_n} more eligible row(s).")


def run_retry_batch(args):
    mod = _load_caller_module(args.lang)
    excel_file = args.excel_file or mod.EXCEL_FILE
    if not os.path.isabs(excel_file) and not os.path.exists(excel_file):
        script_rel = os.path.join(_SCRIPT_DIR, excel_file)
        if os.path.exists(script_rel):
            excel_file = script_rel
    abs_excel = os.path.abspath(excel_file)
    if not os.path.exists(abs_excel):
        raise SystemExit(f"[retry] Excel file not found: {abs_excel}")
    if not zipfile.is_zipfile(abs_excel):
        raise SystemExit(f"[retry] Excel file appears damaged/not a valid .xlsx: {abs_excel}")

    mod.EXCEL_FILE = abs_excel
    if args.debug:
        mod.DEBUG_MODE = True
    if args.save_audio:
        mod.SAVE_TURN_AUDIO = True
    if args.pace is not None:
        if not (0.5 <= args.pace <= 2.0):
            raise SystemExit(f"--pace {args.pace} is out of range (expected 0.5..2.0).")
        mod.SARVAM_TTS_PACE = args.pace

    since_date = _parse_since_date(args.since)
    include_missing_ts = (args.missing_ts == "allow")
    concurrency = max(1, int(args.concurrency))

    eligible, cooldown_waiting, reserved_numbers, stats = _scan_retry_candidates(
        mod,
        abs_excel,
        delay_hours=args.delay_hours,
        max_retries=args.max_retries,
        since_date=since_date,
        today_only=args.today_only,
        include_missing_ts=include_missing_ts,
        start_row=args.start_row,
        order=args.order,
    )
    _print_scan_summary(abs_excel, args.lang, args.delay_hours, args.max_retries, stats, cooldown_waiting, eligible)

    if args.dry_run:
        print("\n[retry] --dry-run enabled — exiting without placing any calls.")
        return

    if not mod.SARVAM_API_KEY:
        raise SystemExit("SARVAM_API_KEY must be set in environment.")
    if mod.requests is None:
        raise SystemExit("Run: pip install requests")
    if mod._plivo_app is None or uvicorn is None:
        raise SystemExit("Run: pip install fastapi \"uvicorn[standard]\"")

    stop_at_str = args.stop_at if args.stop_at is not None else mod.DEFAULT_STOP_AT_TIME
    stop_deadline = mod._resolve_stop_deadline(stop_at_str, explicit=(args.stop_at is not None))
    if stop_deadline and datetime.now() >= stop_deadline:
        print(f"[retry] Auto-stop time ({stop_deadline.strftime('%H:%M')}) already passed — exiting.")
        return

    if not eligible and (args.once or not cooldown_waiting):
        print("\n[retry] Nothing eligible to dial right now.")
        return

    app_password = ""
    if args.email_to and not args.no_email:
        app_password = mod._ensure_email_password(args.email_from, args.email_to)

    # Refresh backup only when valid zip
    try:
        if zipfile.is_zipfile(abs_excel):
            backup_xlsx = os.path.splitext(abs_excel)[0] + ".retry_backup.xlsx"
            shutil.copy2(abs_excel, backup_xlsx)
    except Exception:
        pass

    mod.PLIVO_MODE = True
    server_thread = threading.Thread(
        target=lambda: uvicorn.run(
            mod._plivo_app,
            host="0.0.0.0",
            port=args.port,
            log_level=("info" if mod.DEBUG_MODE else "warning"),
        ),
        daemon=True,
    )
    server_thread.start()
    print(f"  [retry-plivo] local server starting on 0.0.0.0:{args.port} (concurrency={concurrency})...")
    time.sleep(1.5)

    http_base, close_tunnel = mod._open_public_tunnel(
        args.port, public_url=args.public_url, tunnel_provider=args.tunnel
    )
    ws_scheme = "ws://" if http_base.startswith("http://") else "wss://"
    mod._plivo_public_base["http"] = http_base
    mod._plivo_public_base["ws"] = ws_scheme + http_base.split("://", 1)[1]
    print(f"  [retry-plivo] public URL: {http_base}")
    print(f"  [retry-plivo] live dashboard: http://127.0.0.1:{args.port}/dashboard")

    mod._dashboard_init_batch(
        concurrency=concurrency,
        dial_interval_sec=mod.PLIVO_DIAL_STAGGER_SECONDS,
        excel_file=abs_excel,
        from_number=mod.PLIVO_FROM_NUMBER,
        stop_at=(stop_deadline.strftime("%H:%M IST") if stop_deadline else "None"),
        queued_total=len(eligible),
    )

    calls_attempted = 0
    outcome_counts = {}
    stopped_at_cutoff = False
    stopped_by_user = False
    session_dialed_numbers = set()
    active_futures = {}
    free_slots = list(range(1, concurrency + 1))

    def _commit_completed_future(fut, meta):
        nonlocal calls_attempted
        slot_id, cname, phone = meta
        res = fut.result()
        r_num = res["row"]
        _retry_update_row(
            mod,
            abs_excel,
            r_num,
            status=res["status"],
            end_time=res["end_time"],
            duration=res["duration"],
            call_log=res["call_log"],
            remark=res.get("remark"),
            increment_retry=True,
        )
        mod._dashboard_finish_slot(
            slot_id=slot_id,
            row=r_num,
            customer_name=cname,
            phone=phone,
            status=res["status"],
            outcome_label=res["outcome_label"],
            duration=res["duration"],
            call_log=res["call_log"],
        )
        if slot_id is not None:
            free_slots.append(slot_id)
            free_slots.sort()
        calls_attempted += 1
        out_label = res["outcome_label"]
        outcome_counts[out_label] = outcome_counts.get(out_label, 0) + 1
        with mod._CONSOLE_LOCK:
            print(f"  [retry] Row {r_idx_str(r_num)} -> {res['status']} ({out_label})")

    def r_idx_str(r_num):
        return str(r_num)

    with ThreadPoolExecutor(max_workers=concurrency) as executor:
        while not stopped_by_user and not stopped_at_cutoff:
            eligible, cooldown_waiting, blocked_numbers, _ = _scan_retry_candidates(
                mod,
                abs_excel,
                delay_hours=args.delay_hours,
                max_retries=args.max_retries,
                since_date=since_date,
                today_only=args.today_only,
                include_missing_ts=include_missing_ts,
                start_row=args.start_row,
                order=args.order,
                session_dialed_numbers=session_dialed_numbers,
            )

            if not eligible and not active_futures:
                if args.once or not cooldown_waiting:
                    break
                earliest_unlock, next_row, _ = cooldown_waiting[0]
                wait_total = max(1, min(args.poll_seconds, int((earliest_unlock - datetime.now()).total_seconds()) + 1))
                if stop_deadline and datetime.now() + timedelta(seconds=1) >= stop_deadline:
                    stopped_at_cutoff = True
                    break
                with mod._CONSOLE_LOCK:
                    rem_min = max(0.0, (earliest_unlock - datetime.now()).total_seconds() / 60.0)
                    print(f"[retry] {len(cooldown_waiting)} No Answer row(s) still in {args.delay_hours:g}h cooldown "
                          f"(next: row {next_row} in {rem_min:.1f}m at {earliest_unlock.strftime('%H:%M:%S')}). "
                          f"Checking again in {wait_total}s...")
                try:
                    for _ in range(wait_total):
                        if stop_deadline and datetime.now() >= stop_deadline:
                            stopped_at_cutoff = True
                            break
                        time.sleep(1)
                except KeyboardInterrupt:
                    stopped_by_user = True
                    break
                continue

            idx = 0
            while (idx < len(eligible) or active_futures):
                try:
                    while idx < len(eligible) and len(active_futures) < concurrency and not stopped_by_user:
                        if stop_deadline and datetime.now() >= stop_deadline:
                            stopped_at_cutoff = True
                            break

                        _, row_num, cname, raw_mob, _ = eligible[idx]
                        idx += 1

                        # Re-read row right before dialing in case status changed on disk
                        with mod._EXCEL_LOCK:
                            wb_chk = openpyxl.load_workbook(abs_excel, read_only=True, data_only=True)
                            try:
                                ws_chk = mod._get_customer_sheet(wb_chk)
                                hdrs_chk = {str(c.value).strip().lower(): c.column for c in ws_chk[1] if c.value}
                                st_cur = str(ws_chk.cell(row_num, hdrs_chk["call status"]).value or "").strip().lower()
                                raw_mob = ws_chk.cell(row_num, hdrs_chk["mobile number"]).value
                                cname = mod._normalize_customer_name(ws_chk.cell(row_num, hdrs_chk["customer name"]).value)
                            finally:
                                wb_chk.close()

                        if st_cur != "no answer":
                            continue

                        try:
                            number = mod._normalize_plivo_number(raw_mob)
                            clean_10 = mod._clean_phone_number(raw_mob)
                        except ValueError as e:
                            _retry_update_row(mod, abs_excel, row_num, status="Invalid Number",
                                              end_time=datetime.now(), remark=f"Retry invalid mobile: {e}",
                                              increment_retry=True)
                            mod._dashboard_record_skip("invalid")
                            continue

                        dedupe_keys = {k for k in (number, clean_10) if k}
                        if dedupe_keys & blocked_numbers:
                            _retry_update_row(mod, abs_excel, row_num, status="Duplicate Skipped",
                                              end_time=datetime.now(),
                                              remark=f"Retry duplicate skipped ({number})",
                                              increment_retry=True)
                            mod._dashboard_record_skip("duplicate")
                            continue

                        mod._plivo_wait_dial_slot()
                        if stop_deadline and datetime.now() >= stop_deadline:
                            stopped_at_cutoff = True
                            break

                        blocked_numbers.update(dedupe_keys)
                        session_dialed_numbers.update(dedupe_keys)

                        slot_id = free_slots.pop(0) if free_slots else None
                        start_time = datetime.now()
                        _retry_update_row(mod, abs_excel, row_num, status="Calling", start_time=start_time)
                        mod._dashboard_start_slot(slot_id, row_num, cname, number)

                        call_token = uuid.uuid4().hex
                        call_ctx = mod._CallContext(
                            call_token=call_token,
                            row_number=row_num,
                            log_prefix=f"[Retry Row {row_num} | {cname}] ",
                            slot_id=slot_id,
                        )
                        sess = mod._PlivoSession(
                            call_token=call_token,
                            customer_name=cname,
                            row_number=row_num,
                            phone_number=number,
                            call_ctx=call_ctx,
                        )
                        call_ctx.plivo_session = sess
                        mod._register_plivo_session(sess)

                        prewarm_thread = None
                        if mod.TTS_PROVIDER == "sarvam" and mod.SARVAM_API_KEY:
                            prewarm_thread = mod._prewarm_tts_cache(cname)

                        fut = executor.submit(
                            mod._execute_plivo_row_worker,
                            row_num, cname, number, start_time, sess, prewarm_thread,
                        )
                        active_futures[fut] = (slot_id, cname, number, row_num)

                    if (stopped_at_cutoff or stopped_by_user) and active_futures:
                        with mod._CONSOLE_LOCK:
                            why = "Ctrl+C requested" if stopped_by_user else f"Auto-stop time ({stop_deadline.strftime('%H:%M')}) reached"
                            print(f"\n[retry] {why} — draining {len(active_futures)} active call(s) gracefully...")

                    if not active_futures:
                        break

                    done_set, _ = futures_wait(active_futures.keys(), return_when=FIRST_COMPLETED)
                    for done_fut in done_set:
                        slot_id, cname, phone, _ = active_futures.pop(done_fut, (None, "", "", None))
                        _commit_completed_future(done_fut, (slot_id, cname, phone))

                    if (stopped_at_cutoff or stopped_by_user) and not active_futures:
                        break
                    if concurrency == 1 and idx < len(eligible) and not (stopped_at_cutoff or stopped_by_user):
                        time.sleep(mod.WAIT_BETWEEN_CALLS_SECONDS)
                except KeyboardInterrupt:
                    if not stopped_by_user and active_futures:
                        stopped_by_user = True
                        with mod._CONSOLE_LOCK:
                            print(f"\n[retry] Ctrl+C pressed — finishing {len(active_futures)} active call(s) gracefully...")
                        continue
                    for _, (_, _, _, rem_row) in list(active_futures.items()):
                        if rem_row is not None:
                            _retry_update_row(mod, abs_excel, rem_row, status="No Answer",
                                              end_time=datetime.now(),
                                              remark="Retry force-interrupted before completion")
                    close_tunnel()
                    raise

            if args.once:
                break

    with mod._DASHBOARD_LOCK:
        mod._dashboard_state["batch_running"] = False
        mod._dashboard_state["stopped_at_cutoff"] = stopped_at_cutoff
    with mod._EXCEL_DASH_CACHE_LOCK:
        mod._excel_dash_cache["last_check"] = 0.0

    cost_summary = mod._collect_daily_cost_summary()
    if stopped_at_cutoff:
        reason = f"Retry Batch Auto-Stopped at {stop_deadline.strftime('%H:%M')}"
        print(f"\n[retry] Terminated gracefully at {datetime.now().strftime('%H:%M:%S')} (cutoff {stop_deadline.strftime('%H:%M')}).")
    elif stopped_by_user:
        reason = "Retry Batch Stopped by User (Ctrl+C)"
        print(f"\n[retry] Paused cleanly by user (Ctrl+C) — skipping auto-email report.")
    else:
        reason = "3-Hour No Answer Retry Pass Completed"
        print(f"\n[retry] Retry pass finished. Calls attempted: {calls_attempted}, outcomes: {outcome_counts}")

    if args.email_to and not args.no_email and not stopped_by_user and calls_attempted > 0:
        mod.send_excel_report_email(
            abs_excel, args.email_from, args.email_to, app_password,
            reason=reason, calls_attempted=calls_attempted,
            outcome_counts=outcome_counts, cost_summary=cost_summary,
        )
    close_tunnel()


def main():
    parser = argparse.ArgumentParser(
        description="Retry 'No Answer' rows from an Excel sheet after a 3-hour cooldown (without altering existing UAT scripts)."
    )
    parser.add_argument("--lang", choices=["kannada", "hindi"], default="kannada",
                        help="Caller language module to reuse (default: kannada).")
    parser.add_argument("--excel-file", type=str, default=None,
                        help="Excel workbook path (defaults to the chosen language script's EXCEL_FILE).")
    parser.add_argument("--delay-hours", type=float, default=DEFAULT_DELAY_HOURS,
                        help=f"Minimum hours since last attempt before retrying a No Answer row (default: {DEFAULT_DELAY_HOURS}).")
    parser.add_argument("--max-retries", type=int, default=DEFAULT_MAX_RETRIES,
                        help=f"Maximum retry attempts per No Answer row tracked in 'Retry Count' (default: {DEFAULT_MAX_RETRIES}).")
    parser.add_argument("--today-only", action="store_true",
                        help="Only retry No Answer rows whose previous attempt happened today.")
    parser.add_argument("--since", type=str, default=None,
                        help="Only retry No Answer rows attempted on or after YYYY-MM-DD.")
    parser.add_argument("--missing-ts", choices=["allow", "skip"], default="allow",
                        help="How to handle historical No Answer rows with blank timestamps (default: allow).")
    parser.add_argument("--start-row", type=int, default=2,
                        help="Minimum Excel row number to inspect (default: 2).")
    parser.add_argument("--order", choices=["oldest", "newest", "row"], default="oldest",
                        help="Retry ordering among eligible rows (default: oldest missed call first).")
    parser.add_argument("--once", action="store_true",
                        help="Dial currently eligible >=3h rows once and exit (instead of --watch polling for later cooldown unlocks).")
    parser.add_argument("--poll-seconds", type=int, default=DEFAULT_POLL_SECONDS,
                        help=f"Watch-mode sleep interval between cooldown scans (default: {DEFAULT_POLL_SECONDS}s).")
    parser.add_argument("--dry-run", action="store_true",
                        help="Preview eligible vs cooldown-waiting counts and exit without dialing.")
    parser.add_argument("--concurrency", type=int, default=50,
                        help="Max parallel simultaneous retry calls (default: 50).")
    parser.add_argument("--port", type=int, default=DEFAULT_RETRY_PORT,
                        help=f"Local FastAPI port for Plivo webhooks (default: {DEFAULT_RETRY_PORT}, avoids conflict with 8000).")
    parser.add_argument("--public-url", type=str, default=None,
                        help="Public HTTPS URL if already exposed; otherwise opens a Cloudflare quick tunnel.")
    parser.add_argument("--tunnel", choices=["cloudflare", "ngrok"], default="cloudflare",
                        help="Tunnel provider when --public-url is omitted (default: cloudflare).")
    parser.add_argument("--stop-at", type=str, default=None,
                        help="Daily auto-stop time in HH:MM (e.g. 17:00) or 'none'.")
    parser.add_argument("--email-from", type=str, default="")
    parser.add_argument("--email-to", type=str, default="")
    parser.add_argument("--no-email", action="store_true",
                        help="Skip sending summary email on completion.")
    parser.add_argument("--pace", type=float, default=None,
                        help="Optional Sarvam TTS speaking pace override (0.5-2.0).")
    parser.add_argument("--save-audio", action="store_true",
                        help="Save per-turn WAVs under call_audio/.")
    parser.add_argument("--debug", action="store_true",
                        help="Show verbose diagnostic logging.")
    args = parser.parse_args()

    try:
        run_retry_batch(args)
    except KeyboardInterrupt:
        print("\n[retry] Stopped.")


if __name__ == "__main__":
    main()
