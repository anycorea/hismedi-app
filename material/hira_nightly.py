"""Nightly HIRA check: GitHub Actions -> HIRA API -> HIRA_Change pending only.
Environment: HISMEDI_GCP_SERVICE_ACCOUNT_JSON, HISMEDI_HIRA_SERVICE_KEY,
HISMEDI_SPREADSHEET_ID. Never auto-approve changes.
"""
from __future__ import annotations
import json,os,re,time,uuid
import tomllib
from collections import defaultdict
from datetime import datetime,timezone,timedelta
import gspread
import requests
from google.oauth2.service_account import Credentials
from hira_sync_core import fetch_code, resolve_record, price_change,tidy
KST=timezone(timedelta(hours=9))
NEEDED=['변경ID','발견일시','병원품목ID','Hira_코드','변경항목','기존값','신규값','적용일자','고시번호','상태','승인자','승인일시','반영일시','출처','비고']

def read_rows(ws):
    values=ws.get_all_values()
    if not values:raise ValueError(f'{ws.title} is empty')
    heads=[str(x).strip() for x in values[0]]
    return heads,[{h:str(r[i]).strip() if i<len(r) else '' for i,h in enumerate(heads) if h} for r in values[1:] if any(r)]

def main():
    raw = os.environ['HISMEDI_GCP_SERVICE_ACCOUNT_JSON'].strip()

    if not raw:
        raise ValueError("Google service account secret is empty")

    try:
        credentials = json.loads(raw)
        print("Google credentials: JSON format")
    except json.JSONDecodeError:
        config = tomllib.loads(raw)
        credentials = config.get('gcp_service_account', config)
        print("Google credentials: TOML format")

    if not isinstance(credentials, dict) or not all(
        credentials.get(k)
        for k in ('client_email', 'private_key', 'token_uri')
    ):
        raise ValueError("Invalid Google service account credentials")
    key=os.environ['HISMEDI_HIRA_SERVICE_KEY'].strip()
    spreadsheet=os.environ['HISMEDI_SPREADSHEET_ID'].strip()
    print("Spreadsheet ID length:", len(spreadsheet))
    print("Spreadsheet ID suffix:", spreadsheet[-6:])
    print("Service account:", credentials['client_email'])

    if not re.fullmatch(r'[A-Za-z0-9_-]+', spreadsheet):
        raise ValueError("Spreadsheet ID contains invalid characters")

    gc = gspread.authorize(
        Credentials.from_service_account_info(
            credentials,
            scopes=['https://www.googleapis.com/auth/spreadsheets']
        )
    )

    try:
        book = gc.open_by_key(spreadsheet)
        print("Google Spreadsheet connection: SUCCESS")
    except Exception as exc:
        response = getattr(exc, 'response', None)
        print("Google Spreadsheet connection: FAILED")
        if response is not None:
            print("HTTP status:", response.status_code)
            print("Content-Type:", response.headers.get('Content-Type'))
        raise RuntimeError("Google Spreadsheet connection failed") from None
    mh,master=read_rows(book.worksheet('Hospital_Master'))
    ch,changes=read_rows(book.worksheet('HIRA_Change'))
    if not all(k in ch for k in NEEDED):raise ValueError('HIRA_Change schema mismatch')
    by_code=defaultdict(list)
    for r in master:
        code=(r.get('Hira_코드') or '').upper().strip()
        if re.fullmatch(r'[A-Z0-9-]{4,30}',code) and r.get('사용여부','Y').upper()!='N' and r.get('병원품목ID'):
            by_code[code].append(r)
    pending={(r.get('병원품목ID'),r.get('변경항목'),r.get('신규값')) for r in changes if r.get('상태')=='대기'}
    prepared=[];failed=[];ambiguous=[];checked=0
    session=requests.Session()
    for code,rows in sorted(by_code.items()):
        try:
            official=fetch_code(code,key,session=session)
            checked+=1
            for hospital in rows:
                matched,reason=resolve_record(official,hospital,datetime.now(KST).date())
                if not matched:
                    ambiguous.append(f'{code}/{hospital.get("병원품목ID")}: {reason}')
                    continue
                changed=price_change(hospital,matched)
                if not changed:continue
                k=(hospital['병원품목ID'],changed['변경항목'],changed['신규값'])
                if k in pending:continue
                pending.add(k)
                item={'변경ID':uuid.uuid4().hex,'발견일시':datetime.now(KST).isoformat(timespec='seconds'),
                  '병원품목ID':hospital['병원품목ID'],'Hira_코드':code,**changed,
                  '상태':'대기','출처':'심평원 공식 OpenAPI / GitHub Actions', '비고':'새벽 자동점검'}
                prepared.append([item.get(k,'') for k in ch])
        except Exception as exc:
            failed.append(f'{code}: {type(exc).__name__}: {str(exc)[:100]}')
        time.sleep(0.25)
    if prepared:
        book.worksheet('HIRA_Change').append_rows(prepared,value_input_option='RAW')
    print(f'checked={checked} of {len(by_code)} codes; pending_created={len(prepared)}; ambiguous={len(ambiguous)}; errors={len(failed)}')
    for s in (ambiguous+failed)[:60]:print('REVIEW:',s)
    # Fail workflow visibly if some checks failed. Do not claim an exhaustive success.
    if failed:raise RuntimeError(f'{len(failed)} HIRA API checks failed; retry next run')

if __name__=='__main__':main()
