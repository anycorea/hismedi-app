"""Nightly HIRA check comparing consecutive notice Excel files in Google Drive."""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import io
import json
import os
import re
import tomllib
import uuid

from google.auth.transport.requests import Request
from google.oauth2.service_account import Credentials
import gspread
from gspread.exceptions import WorksheetNotFound
from openpyxl import load_workbook
import requests

KST = timezone(timedelta(hours=9))
DEFAULT_DRIVE_FOLDER_ID = '1mUfiKhCXqduvIwCy4k1Ms9JvtR0Q9luu'
HIRA_PRICE_FIELD = 'Hira_상한금액'

NEEDED = [
    '변경ID', '발견일시', '병원품목ID', 'Hira_코드', '변경항목',
    '기존값', '신규값', '적용일자', '고시번호', '상태',
    '승인자', '승인일시', '반영일시', '출처', '비고',
]
STATUS_HEADERS = [
    '실행ID', '시작일시', '종료일시', '상태', '대상코드',
    '점검코드', '신규승인대기', '확인필요', '조회오류', '비고',
]
DETAIL_HEADERS = [
    '실행ID', '병원품목ID', 'Hira_코드', '구분', '사유',
    '확인여부', '확인일시', '확인자',
]
CONFIRMED_VALUES = {'확인완료', '완료', 'Y', 'YES', 'TRUE', '1'}

DRIVE_SCOPE = 'https://www.googleapis.com/auth/drive.readonly'
SHEETS_SCOPE = 'https://www.googleapis.com/auth/spreadsheets'


def normalize_hira_change_field(value):
  """HIRA_Change의 이전 상한가 항목명을 병원 DB 컬럼명으로 해석한다."""
  field = str(value or '').strip()
  return HIRA_PRICE_FIELD if field in ('상한금액', HIRA_PRICE_FIELD) else field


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


def _norm_code(val) -> str:
  return str(val or '').strip().upper()


def _norm_date(val) -> str:
  if val is None:
    return ''
  if hasattr(val, 'strftime'):
    return val.strftime('%Y-%m-%d')
  s = str(val).strip()[:10]
  m = re.fullmatch(r'(\d{4})[-./]?(\d{1,2})[-./]?(\d{1,2})', s)
  if m:
    return f'{m.group(1)}-{int(m.group(2)):02d}-{int(m.group(3)):02d}'
  return s


def _norm_price(val) -> Decimal | None:
  if val is None:
    return None
  if isinstance(val, (int, float, Decimal)):
    try:
      return Decimal(str(val))
    except InvalidOperation:
      return None
  cleaned = re.sub(r'[\s,₩원]', '', str(val).strip())
  if not cleaned or cleaned in ('-', '—', '–', 'None', 'nan', 'NaN'):
    return None
  try:
    return Decimal(cleaned)
  except InvalidOperation:
    return None


def _fmt_price(dec: Decimal | None) -> str:
  if dec is None:
    return ''
  q = dec.normalize()
  s = format(q, 'f')
  return s.rstrip('0').rstrip('.') if '.' in s else s


def _parse_file_meta(name: str):
  m_date = re.search(r'(\d{4})\.(\d{1,2})\.(\d{1,2})', name)
  if not m_date:
    return None
  eff_date = (
      f'{int(m_date.group(1)):04d}-{int(m_date.group(2)):02d}-{int(m_date.group(3)):02d}'
  )
  category = None
  for cat in ('급여', '비급여', '정액수가'):
    if f'({cat})' in name:
      category = cat
      break
  if not category:
    return None
  mod_match = re.search(r'\((\d{1,2})\.(\d{1,2})\.수정\)', name)
  mod_key = (
      f'{int(mod_match.group(1)):02d}-{int(mod_match.group(2)):02d}'
      if mod_match
      else '00-00'
  )
  return {
      'eff_date': eff_date,
      'category': category,
      'sort_key': (eff_date, mod_key, name),
  }


def _drive_request(creds: Credentials, method: str, url: str, **kwargs):
  if not creds.valid:
    creds.refresh(Request())
  headers = dict(kwargs.pop('headers', {}))
  headers['Authorization'] = f'Bearer {creds.token}'
  resp = requests.request(method, url, headers=headers, timeout=30, **kwargs)
  resp.raise_for_status()
  return resp


def list_and_download_xlsx(creds: Credentials, folder_id: str) -> dict[str, dict]:
  q = f"'{folder_id}' in parents and trashed = false"
  params = {
      'q': q,
      'fields': 'files(id, name, mimeType, modifiedTime)',
      'pageSize': 200,
      'includeItemsFromAllDrives': 'true',
      'supportsAllDrives': 'true',
  }
  resp = _drive_request(
      creds, 'GET', 'https://www.googleapis.com/drive/v3/files', params=params
  )
  files = resp.json().get('files', [])

  grouped: dict[str, list[dict]] = defaultdict(list)
  for f in files:
    name = f.get('name', '')
    if not name.lower().endswith('.xlsx'):
      continue
    meta = _parse_file_meta(name)
    if meta:
      grouped[meta['category']].append({**f, **meta})

  selected = []
  for cat, items in grouped.items():
    items.sort(key=lambda x: x['sort_key'])
    if len(items) >= 2:
      selected.append((cat, items[-2], items[-1]))
      print(
          f'Pair [{cat}]: {items[-2]["name"]} -> {items[-1]["name"]}',
          flush=True,
      )
    else:
      print(f'Skip [{cat}]: need at least 2 files (found {len(items)})', flush=True)

  result = {}
  for cat, prev_f, curr_f in selected:
    prev_bytes = _drive_request(
        creds,
        'GET',
        f'https://www.googleapis.com/drive/v3/files/{prev_f["id"]}',
        params={'alt': 'media', 'supportsAllDrives': 'true'},
    ).content
    curr_bytes = _drive_request(
        creds,
        'GET',
        f'https://www.googleapis.com/drive/v3/files/{curr_f["id"]}',
        params={'alt': 'media', 'supportsAllDrives': 'true'},
    ).content
    result[cat] = {'prev_bytes': prev_bytes, 'curr_bytes': curr_bytes}
  return result


def _sheet_to_map(wb, sheet_name: str) -> dict[str, dict]:
  if sheet_name not in wb.sheetnames:
    return {}
  ws = wb[sheet_name]
  rows = ws.iter_rows(values_only=True)
  headers = next(rows, None)
  if not headers:
    return {}
  col_idx = {str(h).strip(): idx for idx, h in enumerate(headers) if h is not None}
  if '코드' not in col_idx:
    return {}

  out = {}
  for r in rows:
    if not r:
      continue
    code = _norm_code(r[col_idx['코드']])
    if not code:
      continue
    get_val = lambda name: r[col_idx[name]] if name in col_idx and col_idx[name] < len(r) else ''
    out[code] = {
        '코드': code,
        '적용일자': _norm_date(get_val('적용일자')),
        '상한금액': _norm_price(get_val('상한금액')),
        '고시번호': str(get_val('고시번호') or '').strip(),
        '품명': str(get_val('품명') or '').strip(),
        '규격': str(get_val('규격') or '').strip(),
    }
  return out


def diff_category(cat: str, prev_bytes: bytes, curr_bytes: bytes):
  wb_prev = load_workbook(io.BytesIO(prev_bytes), read_only=True, data_only=True)
  wb_curr = load_workbook(io.BytesIO(curr_bytes), read_only=True, data_only=True)

  main_sheet = {
      '급여': '급여_품목(인체조직포함)',
      '비급여': '비급여_품목(인체조직포함)',
      '정액수가': '정액수가_품목',
  }[cat]

  prev_main = _sheet_to_map(wb_prev, main_sheet)
  curr_main = _sheet_to_map(wb_curr, main_sheet)

  prev_stop = set(_sheet_to_map(wb_prev, '급여중지및급여중지예정_품목').keys())
  curr_stop = set(_sheet_to_map(wb_curr, '급여중지및급여중지예정_품목').keys())
  newly_stopped = curr_stop - prev_stop

  price_changes = {}
  date_only_changes = {}
  missing_in_curr = set(prev_main.keys()) - set(curr_main.keys())

  for code, c_row in curr_main.items():
    p_row = prev_main.get(code)
    if p_row is None:
      continue
    p_price, c_price = p_row['상한금액'], c_row['상한금액']
    p_date, c_date = p_row['적용일자'], c_row['적용일자']
    if p_price != c_price and c_price is not None:
      price_changes[code] = {
          'prev_price': p_price,
          'curr_price': c_price,
          'prev_date': p_date,
          'curr_date': c_date,
          'notice': c_row['고시번호'],
      }
    elif p_date != c_date:
      date_only_changes[code] = {
          'prev_date': p_date,
          'curr_date': c_date,
          'curr_price': c_price,
          'notice': c_row['고시번호'],
      }

  wb_prev.close()
  wb_curr.close()
  return {
      'price_changes': price_changes,
      'date_only_changes': date_only_changes,
      'newly_stopped': newly_stopped,
      'missing_in_curr': missing_in_curr,
      'curr_main': curr_main,
  }


def main():
  creds_info = load_credentials()
  spreadsheet_id = os.environ['HISMEDI_SPREADSHEET_ID'].strip()
  folder_id = (
      os.environ.get('HISMEDI_HIRA_DRIVE_FOLDER_ID', '').strip()
      or DEFAULT_DRIVE_FOLDER_ID.strip()
  )
  if not re.fullmatch(r'[A-Za-z0-9_-]+', spreadsheet_id):
    raise ValueError('Spreadsheet ID missing or invalid')
  if not re.fullmatch(r'[A-Za-z0-9_-]+', folder_id):
    raise ValueError('Drive folder ID missing or invalid')

  sheets_creds = Credentials.from_service_account_info(
      creds_info, scopes=[SHEETS_SCOPE]
  )
  drive_creds = Credentials.from_service_account_info(
      creds_info, scopes=[DRIVE_SCOPE]
  )

  gc = gspread.authorize(sheets_creds)
  book = gc.open_by_key(spreadsheet_id)
  print('Google Spreadsheet connection: SUCCESS', flush=True)

  log_ws = ensure_sheet(book, 'HIRA_Check_Log', STATUS_HEADERS)
  detail_ws = ensure_sheet(book, 'HIRA_Check_Detail', DETAIL_HEADERS)
  change_ws = book.worksheet('HIRA_Change')

  run_id = uuid.uuid4().hex
  started = datetime.now(KST).isoformat(timespec='seconds')
  log_ws.append_row(
      [run_id, started, '', '진행중', '', '', '', '', '', ''],
      value_input_option='RAW',
  )

  stats = {'total': 0, 'checked': 0, 'created': 0, 'ambiguous': 0, 'errors': 0}
  state = '실패'
  note = '점검 중단'

  try:
    mh, master = read_rows(book.worksheet('Hospital_Master'))
    if not all(
        k in mh for k in ('병원품목ID', 'Hira_코드', 'Hira_상한금액', '사용여부')
    ):
      raise ValueError('Hospital_Master schema mismatch')
    ch, changes = read_rows(change_ws)
    if not all(k in ch for k in NEEDED):
      raise ValueError('HIRA_Change schema mismatch')

    active_by_code = defaultdict(list)
    for r in master:
      code = _norm_code(r.get('Hira_코드'))
      if (
          re.fullmatch(r'[A-Z0-9-]{4,30}', code)
          and (r.get('사용여부') or 'Y').upper() != 'N'
          and r.get('병원품목ID')
      ):
        active_by_code[code].append(r)

    stats['total'] = len(active_by_code)
    stats['checked'] = len(active_by_code)

    cat_bundles = list_and_download_xlsx(drive_creds, folder_id)
    cat_diffs = {
        cat: diff_category(cat, b['prev_bytes'], b['curr_bytes'])
        for cat, b in cat_bundles.items()
    }

    pending = {
        (r.get('병원품목ID'), normalize_hira_change_field(r.get('변경항목')), r.get('신규값'))
        for r in changes
        if r.get('상태') == '대기'
    }
    _, existing_details = read_rows(detail_ws)

    confirmed_review_keys = {
        (
            str(r.get('병원품목ID', '')).strip(),
            _norm_code(r.get('Hira_코드', '')),
            str(r.get('사유', '')).strip(),
        )
        for r in existing_details
        if str(r.get('구분', '')).strip() == '확인필요'
        and str(r.get('확인여부', '')).strip().upper() in CONFIRMED_VALUES
    }

    seen_reviews = {
        (
            str(r.get('병원품목ID', '')).strip(),
            _norm_code(r.get('Hira_코드', '')),
            str(r.get('구분', '')).strip(),
            str(r.get('사유', '')).strip(),
        )
        for r in existing_details
        if str(r.get('구분', '')).strip() == '확인필요'
    }

    prepared = []
    detail_to_append = []
    now_iso = datetime.now(KST).isoformat(timespec='seconds')

    for code, rows in sorted(active_by_code.items()):
      for cat, diff in cat_diffs.items():
        if code in diff['price_changes']:
          info = diff['price_changes'][code]
          new_price_str = _fmt_price(info['curr_price'])
          for hosp in rows:
            hosp_price = _norm_price(hosp.get('Hira_상한금액'))
            if hosp_price == info['curr_price']:
              continue
            old_price_str = _fmt_price(hosp_price) or str(hosp.get('Hira_상한금액') or '').strip()
            key_tuple = (hosp['병원품목ID'], HIRA_PRICE_FIELD, new_price_str)
            if key_tuple in pending:
              continue
            pending.add(key_tuple)
            item = {
                '변경ID': uuid.uuid4().hex,
                '발견일시': now_iso,
                '병원품목ID': hosp['병원품목ID'],
                'Hira_코드': code,
                '변경항목': HIRA_PRICE_FIELD,
                '기존값': old_price_str,
                '신규값': new_price_str,
                '적용일자': info['curr_date'],
                '고시번호': info['notice'],
                '상태': '대기',
                '출처': f'구글드라이브 고시비교({cat})',
                '비고': f'{info["prev_date"]} -> {info["curr_date"]} 상한가 변동',
            }
            prepared.append([item.get(col, '') for col in ch])

        if code in diff['newly_stopped'] or code in diff['missing_in_curr'] or code in diff['date_only_changes']:
          reasons = []
          if code in diff['newly_stopped']:
            reasons.append(f'{cat} 급여중지/예정 시트 신규 반영')
          if code in diff['missing_in_curr']:
            reasons.append(f'{cat} 최신 고시 목록에서 제외')
          if code in diff['date_only_changes']:
            d_info = diff['date_only_changes'][code]
            reasons.append(f'{cat} 적용일자 변경({d_info["prev_date"]} -> {d_info["curr_date"]})')
          reason_str = ' / '.join(reasons)
          for hosp in rows:
            hosp_id = str(hosp.get('병원품목ID', '')).strip()
            if (hosp_id, code, reason_str) in confirmed_review_keys:
              continue
            stats['ambiguous'] += 1
            rk = (hosp_id, code, '확인필요', reason_str)
            if rk not in seen_reviews:
              seen_reviews.add(rk)
              detail_to_append.append(
                  [run_id, hosp_id, code, '확인필요', reason_str, '', '', '']
              )

    if detail_to_append:
      detail_ws.append_rows(detail_to_append, value_input_option='RAW')
    if prepared:
      change_ws.append_rows(prepared, value_input_option='RAW')
      stats['created'] = len(prepared)

    state = '확인필요' if stats['ambiguous'] else '완료'
    note = f'드라이브 고시 비교 완료 (대기 {stats["created"]}건, 확인필요 {stats["ambiguous"]}건)'
  except Exception as exc:
    stats['errors'] += 1
    note = f'{type(exc).__name__}: {exc}'.strip(': ')[:180]
    raise RuntimeError('Nightly check failed: ' + note) from None
  finally:
    rows = log_ws.col_values(1)
    row = next((i for i, v in enumerate(rows, 1) if v == run_id), None)
    if row is not None:
      log_ws.update(
          range_name=f'A{row}:J{row}',
          values=[[
              run_id,
              started,
              datetime.now(KST).isoformat(timespec='seconds'),
              state,
              stats['total'],
              stats['checked'],
              stats['created'],
              stats['ambiguous'],
              stats['errors'],
              note,
          ]],
          value_input_option='RAW',
      )


if __name__ == '__main__':
  main()
