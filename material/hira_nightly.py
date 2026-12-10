"""Fast nightly HIRA check centered on effective-start-date (적용시작일자) changes."""
from __future__ import annotations

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
import json
import os
import re
import threading
import time
import tomllib
import uuid

from google.oauth2.service_account import Credentials
import gspread
from gspread.exceptions import WorksheetNotFound
import requests

from hira_sync_core import assess_price, fetch_code, resolve_record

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
DETAIL_HEADERS = ['실행ID', '병원품목ID', 'Hira_코드', '구분', '사유']
STATE_HEADERS = [
    'Hira_코드', '적용시작일자', '상한금액', '고시번호', '최종확인일시'
]

MAX_WORKERS = 6
REQUEST_INTERVAL_SEC = 0.05
MAX_RETRIES = 0
FORCED_TIMEOUT = (2, 4)
CONSECUTIVE_ERROR_BAILOUT = 8
MAX_ERROR_DETAIL_ROWS = 5
SOFT_TIME_LIMIT_SEC = 3 * 60
FAILURE_ERROR_RATIO = 0.40
_thread_local = threading.local()


def get_session() -> requests.Session:
  sess = getattr(_thread_local, 'session', None)
  if sess is None:
    sess = requests.Session()
    orig_request = sess.request

    def wrapped(method, url, **kwargs):
      kwargs['timeout'] = FORCED_TIMEOUT
      return orig_request(method, url, **kwargs)

    sess.request = wrapped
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


def ensure_sheet(book, title: str, headers: list[str], rows: int = 1000):
  try:
    sheet = book.worksheet(title)
  except WorksheetNotFound:
    sheet = book.add_worksheet(title=title, rows=rows, cols=len(headers))
  header = sheet.row_values(1)
  end_col = chr(ord('A') + len(headers) - 1)
  if not header:
    sheet.update(
        range_name=f'A1:{end_col}1', values=[headers], value_input_option='RAW'
    )
  elif header != headers:
    raise ValueError(f'{title} schema mismatch')
  return sheet


def _norm_date(val: str) -> str:
  digits = re.sub(r'\D', '', str(val or ''))
  if len(digits) == 8:
    return f'{digits[:4]}-{digits[4:6]}-{digits[6:8]}'
  return str(val or '').strip()


def _extract_start_date(matched: dict) -> str:
  for k in (
      '적용시작일자', '적용일자', 'adtFrDd', 'startDate', 'effStartDt', 'applyDt'
  ):
    if k in matched and str(matched[k]).strip():
      return _norm_date(matched[k])
  return ''


def _extract_price(matched: dict) -> str:
  for k in ('상한금액', '신규상한가', 'maxAmt', 'price', 'amt'):
    if k in matched and str(matched[k]).strip():
      return str(matched[k]).strip()
  return ''


def _extract_notice(matched: dict) -> str:
  for k in ('고시번호', 'noticeNo', 'gosiNo'):
    if k in matched and str(matched[k]).strip():
      return str(matched[k]).strip()
  return ''


def _fetch_worker(code: str, key: str):
  sess = get_session()
  time.sleep(REQUEST_INTERVAL_SEC)
  return fetch_code(code, key, session=sess)


def load_credentials() -> dict:
  raw = os.environ['HISMEDI_GCP_SERVICE_ACCOUNT_JSON'].strip()
  if not raw:
    raise ValueError('Google service account secret is empty')
  try:
    creds = json.loads(raw)
    print('Google credentials: JSON format', flush=True)
  except json.JSONDecodeError:
    config = tomllib.loads(raw)
    creds = config.get('gcp_service_account', config)
    print('Google credentials: TOML format', flush=True)
  if not isinstance(creds, dict) or not all(
      creds.get(k) for k in ('client_email', 'private_key', 'token_uri')
  ):
    raise ValueError('Invalid Google service account credentials')
  return creds


def main():
  credentials = load_credentials()
  key = os.environ['HISMEDI_HIRA_SERVICE_KEY'].strip()
  spreadsheet = os.environ['HISMEDI_SPREADSHEET_ID'].strip()
  if not key:
    raise ValueError('HIRA service key is empty')
  if not re.fullmatch(r'[A-Za-z0-9_-]+', spreadsheet):
    raise ValueError('Spreadsheet ID missing or invalid')

  gc = gspread.authorize(
      Credentials.from_service_account_info(
          credentials,
          scopes=['https://www.googleapis.com/auth/spreadsheets'],
      )
  )
  try:
    book = gc.open_by_key(spreadsheet)
  except Exception as exc:
    response = getattr(exc, 'response', None)
    print(
        'Google connection failed; HTTP:',
        getattr(response, 'status_code', 'unknown'),
        flush=True,
    )
    raise RuntimeError('Google Spreadsheet connection failed') from None
  print('Google Spreadsheet connection: SUCCESS', flush=True)

  log_ws = ensure_sheet(book, 'HIRA_Check_Log', STATUS_HEADERS)
  run_id = uuid.uuid4().hex
  started = datetime.now(KST).isoformat(timespec='seconds')
  log_ws.append_row(
      [run_id, started, '', '진행중', '', '', '', '', '', ''],
      value_input_option='RAW',
  )

  stats = {
      'total': None,
      'checked': 0,
      'created': 0,
      'ambiguous': 0,
      'errors': 0,
      'timed_out': False,
      'aborted_api': False,
      'sample_error': '',
  }
  state = '실패'
  note = '점검 중단'

  try:
    check(book, key, stats, run_id)
    attempted = stats['checked'] + stats['errors']
    err_ratio = (stats['errors'] / attempted) if attempted else 1.0

    if (
        stats['aborted_api']
        or stats['checked'] == 0
        or err_ratio >= FAILURE_ERROR_RATIO
    ):
      state = '실패'
      note = (
          f"API 오류 과다 ({stats['errors']}/{attempted}건,"
          f" {stats['sample_error']})"
      ).strip()
      raise RuntimeError(note)
    if stats['timed_out'] or stats['errors'] > 0:
      state = '부분완료'
      parts = []
      if stats['timed_out']:
        parts.append(f"시간상한({SOFT_TIME_LIMIT_SEC // 60}분) 도달")
      if stats['errors'] > 0:
        parts.append(f"조회오류 {stats['errors']}건 ({stats['sample_error']})")
      note = '; '.join(parts)
    else:
      state = '확인필요' if stats['ambiguous'] or not stats['total'] else '완료'
      note = '적용시작일자 변동 기준 상한가 대기 등록'
  except Exception as exc:
    detail_msg = f'{type(exc).__name__}: {exc}'.strip(': ')
    note = detail_msg[:180]
    raise RuntimeError('Nightly check failed: ' + note) from None
  finally:
    rows = log_ws.col_values(1)
    row = next((i for i, v in enumerate(rows, 1) if v == run_id), None)
    if row is None:
      raise RuntimeError('Check log row missing')
    log_ws.update(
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


def check(book, key, stats, run_id):
  t0 = time.monotonic()
  mh, master = read_rows(book.worksheet('Hospital_Master'))
  if not all(
      k in mh for k in ('병원품목ID', 'Hira_코드', 'Hira_상한금액', '사용여부')
  ):
    raise ValueError('Hospital_Master schema mismatch')
  ch, changes = read_rows(book.worksheet('HIRA_Change'))
  if not all(k in ch for k in NEEDED):
    raise ValueError('HIRA_Change schema mismatch')

  state_ws = ensure_sheet(book, 'HIRA_Price_State', STATE_HEADERS)
  state_vals = state_ws.get_all_values()
  prev_state = {}
  if len(state_vals) > 1:
    for r in state_vals[1:]:
      if r and str(r[0]).strip():
        c = str(r[0]).strip().upper()
        prev_state[c] = {
            '적용시작일자': _norm_date(r[1] if len(r) > 1 else ''),
            '상한금액': str(r[2]).strip() if len(r) > 2 else '',
            '고시번호': str(r[3]).strip() if len(r) > 3 else '',
        }

  detail_ws = ensure_sheet(book, 'HIRA_Check_Detail', DETAIL_HEADERS)
  _, existing_details = read_rows(detail_ws)
  seen_review_keys = {
      (
          r.get('병원품목ID', ''),
          r.get('Hira_코드', ''),
          r.get('구분', ''),
          r.get('사유', ''),
      )
      for r in existing_details
      if r.get('구분') == '확인필요'
  }

  by_code = defaultdict(list)
  for r in master:
    code = (r.get('Hira_코드') or '').upper().strip()
    if (
        re.fullmatch(r'[A-Z0-9-]{4,30}', code)
        and r.get('사용여부', 'Y').upper() != 'N'
        and r.get('병원품목ID')
    ):
      by_code[code].append(r)

  items = sorted(by_code.items())
  stats['total'] = len(items)
  print(
      f'Loaded {len(items)} active HIRA codes (workers={MAX_WORKERS},'
      ' mode=start-date-first)',
      flush=True,
  )

  pending = {
      (r.get('병원품목ID'), r.get('변경항목'), r.get('신규값'))
      for r in changes
      if r.get('상태') == '대기'
  }
  prepared, failed, ambiguous, detail_to_append = [], [], [], []
  error_detail_added = 0
  consecutive_errors = 0
  checked = 0
  now_iso = datetime.now(KST).isoformat(timespec='seconds')
  today = datetime.now(KST).date()

  batch_size = MAX_WORKERS * 4
  with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
    for start in range(0, len(items), batch_size):
      if time.monotonic() - t0 >= SOFT_TIME_LIMIT_SEC:
        stats['timed_out'] = True
        print(
            f'Soft time limit reached at {checked}/{len(items)} codes; saving'
            ' progress...',
            flush=True,
        )
        break

      batch = items[start : start + batch_size]
      future_map = {
          pool.submit(_fetch_worker, code, key): (code, rows)
          for code, rows in batch
      }

      for fut in as_completed(future_map):
        code, rows = future_map[fut]
        try:
          official = fut.result()
          consecutive_errors = 0
          checked += 1
          stats['checked'] = checked

          sample_matched = None
          for hospital in rows:
            matched, reason = resolve_record(official, hospital, today)
            if not matched:
              stats['ambiguous'] += 1
              ambiguous.append(reason)
              rk = (hospital.get('병원품목ID', ''), code, '확인필요', reason)
              if rk not in seen_review_keys:
                seen_review_keys.add(rk)
                detail_to_append.append(
                    [run_id, hospital.get('병원품목ID', ''), code, '확인필요', reason]
                )
              continue

            if sample_matched is None:
              sample_matched = matched

            new_start_dt = _extract_start_date(matched)
            prev_row = prev_state.get(code, {})
            prev_start_dt = prev_row.get('적용시작일자', '')

            # 적용시작일자가 바뀌지 않았고 기존 상한가도 일치하면 스킵
            status, changed, reason = assess_price(hospital, matched)
            if status == 'review':
              stats['ambiguous'] += 1
              ambiguous.append(reason)
              rk = (hospital['병원품목ID'], code, '확인필요', reason)
              if rk not in seen_review_keys:
                seen_review_keys.add(rk)
                detail_to_append.append(
                    [run_id, hospital['병원품목ID'], code, '확인필요', reason]
                )
              continue
            if status == 'unpriced' or not changed:
              continue

            # 적용시작일자가 새로 갱신되었거나 기존에 없던 변동만 반영
            if prev_start_dt and new_start_dt and new_start_dt == prev_start_dt:
              continue

            key_tuple = (
                hospital['병원품목ID'],
                changed.get('변경항목', ''),
                changed.get('신규값', ''),
            )
            if key_tuple in pending:
              continue
            pending.add(key_tuple)

            item = {
                '변경ID': uuid.uuid4().hex,
                '발견일시': now_iso,
                '병원품목ID': hospital['병원품목ID'],
                'Hira_코드': code,
                **changed,
                '상태': '대기',
                '출처': '심평원 OpenAPI / 적용시작일자 기준',
                '비고': (
                    f'적용시작일자 변동 ({prev_start_dt or "초기"} ->'
                    f' {new_start_dt or "미기재"})'
                ),
            }
            prepared.append([item.get(col, '') for col in ch])

          if sample_matched is not None:
            prev_state[code] = {
                '적용시작일자': _extract_start_date(sample_matched),
                '상한금액': _extract_price(sample_matched),
                '고시번호': _extract_notice(sample_matched),
                '최종확인일시': now_iso,
            }

        except Exception as exc:
          stats['errors'] += 1
          consecutive_errors += 1
          err_detail = f'{type(exc).__name__}: {exc}'.strip(': ')[:200]
          if not stats['sample_error']:
            stats['sample_error'] = err_detail
          failed.append(f'{code}: {err_detail}')
          if error_detail_added < MAX_ERROR_DETAIL_ROWS:
            detail_to_append.append([run_id, '', code, '조회오류', err_detail])
            error_detail_added += 1

      done_so_far = min(start + len(batch), len(items))
      if done_so_far % 96 < batch_size or done_so_far == len(items):
        elapsed = int(time.monotonic() - t0)
        print(
            f'Progress: {done_so_far}/{len(items)} codes ({elapsed}s,'
            f' errors={len(failed)})',
            flush=True,
        )

      if consecutive_errors >= CONSECUTIVE_ERROR_BAILOUT:
        stats['aborted_api'] = True
        print(
            f'Stopping early after {consecutive_errors} consecutive API errors'
            f' ({stats["sample_error"]})',
            flush=True,
        )
        break

  if prev_state:
    state_rows = [
        [
            c,
            info.get('적용시작일자', ''),
            info.get('상한금액', ''),
            info.get('고시번호', ''),
            info.get('최종확인일시', now_iso),
        ]
        for c, info in sorted(prev_state.items())
    ]
    end_col = chr(ord('A') + len(STATE_HEADERS) - 1)
    state_ws.clear()
    state_ws.update(
        range_name=f'A1:{end_col}{len(state_rows) + 1}',
        values=[STATE_HEADERS, *state_rows],
        value_input_option='RAW',
    )

  if detail_to_append:
    detail_ws.append_rows(detail_to_append, value_input_option='RAW')
  if prepared:
    book.worksheet('HIRA_Change').append_rows(prepared, value_input_option='RAW')
    stats['created'] = len(prepared)

  print(
      f'checked={checked} of {len(items)} codes; pending_created={len(prepared)};'
      f' ambiguous={len(ambiguous)}; errors={len(failed)}',
      flush=True,
  )
  print(
      'Review count:', len(ambiguous), 'API error count:', len(failed), flush=True
  )
  if failed:
    print('Sample error:', failed[0], flush=True)


if __name__ == '__main__':
  main()
