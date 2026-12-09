"""Nightly HIRA check: GitHub Actions -> HIRA API -> HIRA_Change pending only.
Environment: HISMEDI_GCP_SERVICE_ACCOUNT_JSON, HISMEDI_HIRA_SERVICE_KEY,
HISMEDI_SPREADSHEET_ID. Never auto-approve changes.
"""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor, as_completed
import json, os, re, threading, time, uuid
import tomllib
from collections import defaultdict
from datetime import datetime, timezone, timedelta
import gspread
from gspread.exceptions import WorksheetNotFound
import requests
from google.oauth2.service_account import Credentials
from hira_sync_core import fetch_code, resolve_record, assess_price, tidy

KST = timezone(timedelta(hours=9))
NEEDED = [
    '변경ID', '발견일시', '병원품목ID', 'Hira_코드', '변경항목',
    '기존값', '신규값', '적용일자', '고시번호', '상태',
    '승인자', '승인일시', '반영일시', '출처', '비고',
]
STATUS_HEADERS = [
    '실행ID', '시작일시', '종료일시', '상태', '대상코드',
    '점검코드', '신규승인대기', '확인필요', '조회오류', '비고',
]

MAX_WORKERS = 2
REQUEST_INTERVAL_SEC = 0.25
MAX_RETRIES = 2
SOFT_TIME_LIMIT_SEC = 35 * 60
_thread_local = threading.local()


def get_session() -> requests.Session:
    sess = getattr(_thread_local, 'session', None)
    if sess is None:
        sess = requests.Session()
        _thread_local.session = sess
    return sess


def read_rows(ws):
    values = ws.get_all_values()
    if not values:
        raise ValueError(f'{ws.title} is empty')
    heads = [str(x).strip() for x in values[0]]
    return heads, [
        {h: str(r[i]).strip() if i < len(r) else '' for i, h in enumerate(heads) if h}
        for r in values[1:]
        if any(r)
    ]


def status_sheet(book):
    try:
        sheet = book.worksheet('HIRA_Check_Log')
    except WorksheetNotFound:
        sheet = book.add_worksheet(title='HIRA_Check_Log', rows=1000, cols=len(STATUS_HEADERS))
    header = sheet.row_values(1)
    if not header:
        sheet.update(range_name='A1:J1', values=[STATUS_HEADERS], value_input_option='RAW')
    elif header != STATUS_HEADERS:
        raise ValueError('HIRA_Check_Log schema mismatch')
    return sheet


def main():
    raw = os.environ['HISMEDI_GCP_SERVICE_ACCOUNT_JSON'].strip()
    if not raw:
        raise ValueError('Google service account secret is empty')
    try:
        credentials = json.loads(raw)
        print('Google credentials: JSON format', flush=True)
    except json.JSONDecodeError:
        config = tomllib.loads(raw)
        credentials = config.get('gcp_service_account', config)
        print('Google credentials: TOML format', flush=True)
    if not isinstance(credentials, dict) or not all(
        credentials.get(k) for k in ('client_email', 'private_key', 'token_uri')
    ):
        raise ValueError('Invalid Google service account credentials')

    key = os.environ['HISMEDI_HIRA_SERVICE_KEY'].strip()
    spreadsheet = os.environ['HISMEDI_SPREADSHEET_ID'].strip()
    if not key:
        raise ValueError('HIRA service key is empty')
    if not re.fullmatch(r'[A-Za-z0-9_-]+', spreadsheet):
        raise ValueError('Spreadsheet ID missing or invalid')

    gc = gspread.authorize(
        Credentials.from_service_account_info(
            credentials, scopes=['https://www.googleapis.com/auth/spreadsheets']
        )
    )
    try:
        book = gc.open_by_key(spreadsheet)
    except Exception as exc:
        response = getattr(exc, 'response', None)
        print('Google connection failed; HTTP:', getattr(response, 'status_code', 'unknown'), flush=True)
        raise RuntimeError('Google Spreadsheet connection failed') from None
    print('Google Spreadsheet connection: SUCCESS', flush=True)

    sheet = status_sheet(book)
    run_id = uuid.uuid4().hex
    started = datetime.now(KST).isoformat(timespec='seconds')
    sheet.append_row([run_id, started, '', '진행중', '', '', '', '', '', ''], value_input_option='RAW')

    stats = {'total': None, 'checked': 0, 'created': 0, 'ambiguous': 0, 'errors': 0, 'timed_out': False}
    state = '실패'
    note = '점검 중단'
    try:
        check(book, key, stats, run_id)
        if stats['timed_out']:
            state = '부분완료'
            note = f"시간상한({SOFT_TIME_LIMIT_SEC // 60}분) 도달로 일부만 점검"
        else:
            state = '확인필요' if stats['ambiguous'] or not stats['total'] else '완료'
            note = '신규 승인대기만 등록; 확인필요는 품목 건수'
    except Exception as exc:
        note = type(exc).__name__
        raise RuntimeError('Nightly check failed: ' + note) from None
    finally:
        rows = sheet.col_values(1)
        row = next((i for i, v in enumerate(rows, 1) if v == run_id), None)
        if row is None:
            raise RuntimeError('Check log row missing')
        sheet.update(
            range_name=f'A{row}:J{row}',
            values=[[
                run_id,
                started,
                datetime.now(KST).isoformat(timespec='seconds'),
                state,
                stats['total'] if stats['total'] is not None else '',
                stats['checked'],
                stats['created'],
                stats['ambiguous'],
                stats['errors'],
                note,
            ]],
            value_input_option='RAW',
        )


def _fetch_worker(code: str, key: str):
    last_exc = None
    for attempt in range(MAX_RETRIES + 1):
        time.sleep(REQUEST_INTERVAL_SEC * (attempt + 1))
        try:
            return fetch_code(code, key, session=get_session())
        except Exception as exc:
            last_exc = exc
            if attempt < MAX_RETRIES:
                time.sleep(1.5 * (attempt + 1))
    raise last_exc


def check(book, key, stats, run_id):
    t0 = time.monotonic()
    mh, master = read_rows(book.worksheet('Hospital_Master'))
    if not all(k in mh for k in ('병원품목ID', 'Hira_코드', 'Hira_상한금액', '사용여부')):
        raise ValueError('Hospital_Master schema mismatch')
    ch, changes = read_rows(book.worksheet('HIRA_Change'))
    if not all(k in ch for k in NEEDED):
        raise ValueError('HIRA_Change schema mismatch')

    by_code = defaultdict(list)
    for r in master:
        code = (r.get('Hira_코드') or '').upper().strip()
        if re.fullmatch(r'[A-Z0-9-]{4,30}', code) and r.get('사용여부', 'Y').upper() != 'N' and r.get('병원품목ID'):
            by_code[code].append(r)

    items = sorted(by_code.items())
    stats['total'] = len(items)
    print(f'Loaded {len(items)} unique HIRA codes (workers={MAX_WORKERS})', flush=True)

    pending = {
        (r.get('병원품목ID'), r.get('변경항목'), r.get('신규값'))
        for r in changes
        if r.get('상태') == '대기'
    }
    prepared, failed, ambiguous, review = [], [], [], []
    checked = 0
    today = datetime.now(KST).date()

    batch_size = MAX_WORKERS * 5
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        for start in range(0, len(items), batch_size):
            if time.monotonic() - t0 >= SOFT_TIME_LIMIT_SEC:
                stats['timed_out'] = True
                print(f'Soft time limit reached at {checked}/{len(items)} codes; saving progress...', flush=True)
                break

            batch = items[start : start + batch_size]
            future_map = {pool.submit(_fetch_worker, code, key): (code, rows) for code, rows in batch}

            for fut in as_completed(future_map):
                code, rows = future_map[fut]
                try:
                    official = fut.result()
                    checked += 1
                    stats['checked'] = checked
                    for hospital in rows:
                        matched, reason = resolve_record(official, hospital, today)
                        if not matched:
                            stats['ambiguous'] += 1
                            ambiguous.append(reason)
                            review.append([run_id, hospital.get('병원품목ID', ''), code, '확인필요', reason])
                            continue
                        status, changed, reason = assess_price(hospital, matched)
                        if status == 'review':
                            stats['ambiguous'] += 1
                            ambiguous.append(reason)
                            review.append([run_id, hospital['병원품목ID'], code, '확인필요', reason])
                        elif status == 'unpriced':
                            review.append([run_id, hospital['병원품목ID'], code, '참고', reason])
                        if not changed:
                            continue
                        k = (hospital['병원품목ID'], changed['변경항목'], changed['신규값'])
                        if k in pending:
                            continue
                        pending.add(k)
                        item = {
                            '변경ID': uuid.uuid4().hex,
                            '발견일시': datetime.now(KST).isoformat(timespec='seconds'),
                            '병원품목ID': hospital['병원품목ID'],
                            'Hira_코드': code,
                            **changed,
                            '상태': '대기',
                            '출처': '심평원 공식 OpenAPI / GitHub Actions',
                            '비고': '새벽 자동점검',
                        }
                        prepared.append([item.get(col, '') for col in ch])
                except Exception as exc:
                    stats['errors'] += 1
                    err_detail = f'{type(exc).__name__}: {exc}'
                    failed.append(f'{code}: {err_detail}')
                    review.append([run_id, '', code, '조회오류', err_detail[:200]])

            done_so_far = min(start + len(batch), len(items))
            if done_so_far % 100 < batch_size or done_so_far == len(items):
                elapsed = int(time.monotonic() - t0)
                print(
                    f'Progress: {done_so_far}/{len(items)} codes ({elapsed}s, errors={len(failed)})',
                    flush=True,
                )

    headers = ['실행ID', '병원품목ID', 'Hira_코드', '구분', '사유']
    try:
        detail = book.worksheet('HIRA_Check_Detail')
    except WorksheetNotFound:
        detail = book.add_worksheet(title='HIRA_Check_Detail', rows=1000, cols=len(headers))
    if not detail.row_values(1):
        detail.update(range_name='A1:E1', values=[headers], value_input_option='RAW')
    elif detail.row_values(1) != headers:
        raise ValueError('HIRA_Check_Detail schema mismatch')
    if review:
        detail.append_rows(review, value_input_option='RAW')
    if prepared:
        book.worksheet('HIRA_Change').append_rows(prepared, value_input_option='RAW')
        stats['created'] = len(prepared)

    print(
        f'checked={checked} of {len(items)} codes; pending_created={len(prepared)}; '
        f'ambiguous={len(ambiguous)}; errors={len(failed)}',
        flush=True,
    )
    print('Review count:', len(ambiguous), 'API error count:', len(failed), flush=True)
    if failed:
        print('Sample error:', failed[0], flush=True)
        raise RuntimeError(f'{len(failed)} HIRA API checks failed; retry next run')


if __name__ == '__main__':
    main()
