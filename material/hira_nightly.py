"""Nightly HIRA check: GitHub Actions -> HIRA API -> HIRA_Change pending only.
Environment: HISMEDI_GCP_SERVICE_ACCOUNT_JSON, HISMEDI_HIRA_SERVICE_KEY,
HISMEDI_SPREADSHEET_ID. Never auto-approve changes.
"""
from __future__ import annotations
import json,os,re,time,uuid
import tomllib
from gspread.exceptions import WorksheetNotFound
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

STATUS_HEADERS=['실행ID','시작일시','종료일시','상태','대상코드','점검코드','신규승인대기','확인필요','조회오류','비고']

def status_sheet(book):
    try:
        sheet=book.worksheet('HIRA_Check_Log')
    except WorksheetNotFound:
        sheet=book.add_worksheet(title='HIRA_Check_Log',rows=1000,cols=len(STATUS_HEADERS))
    header=sheet.row_values(1)
    if not header:
        sheet.update(range_name='A1:J1',values=[STATUS_HEADERS],value_input_option='RAW')
    elif header != STATUS_HEADERS:
        raise ValueError('HIRA_Check_Log schema mismatch')
    return sheet

def main():
    raw=os.environ['HISMEDI_GCP_SERVICE_ACCOUNT_JSON'].strip()
    if not raw: raise ValueError('Google service account secret is empty')
    try:
        credentials=json.loads(raw)
        print('Google credentials: JSON format')
    except json.JSONDecodeError:
        config=tomllib.loads(raw)
        credentials=config.get('gcp_service_account',config)
        print('Google credentials: TOML format')
    if not isinstance(credentials,dict) or not all(credentials.get(k) for k in ('client_email','private_key','token_uri')):
        raise ValueError('Invalid Google service account credentials')
    key=os.environ['HISMEDI_HIRA_SERVICE_KEY'].strip()
    spreadsheet=os.environ['HISMEDI_SPREADSHEET_ID'].strip()
    if not key: raise ValueError('HIRA service key is empty')
    if not re.fullmatch(r'[A-Za-z0-9_-]+',spreadsheet): raise ValueError('Spreadsheet ID missing or invalid')
    gc=gspread.authorize(Credentials.from_service_account_info(credentials,scopes=['https://www.googleapis.com/auth/spreadsheets']))
    try:
        book=gc.open_by_key(spreadsheet)
    except Exception as exc:
        response=getattr(exc,'response',None)
        print('Google connection failed; HTTP:',getattr(response,'status_code','unknown'))
        raise RuntimeError('Google Spreadsheet connection failed') from None
    print('Google Spreadsheet connection: SUCCESS')
    sheet=status_sheet(book)
    run_id=uuid.uuid4().hex
    started=datetime.now(KST).isoformat(timespec='seconds')
    sheet.append_row([run_id,started,'','진행중','','','','','',''],value_input_option='RAW')
    stats={'total':None,'checked':0,'created':0,'ambiguous':0,'errors':0}
    state='실패'; note='점검 중단'
    try:
        check(book,key,stats,run_id)
        state='확인필요' if stats['ambiguous'] or not stats['total'] else '완료'
        note='신규 승인대기만 등록; 확인필요는 품목 건수'
    except Exception as exc:
        note=type(exc).__name__
        raise RuntimeError('Nightly check failed: '+note) from None
    finally:
        rows=sheet.col_values(1)
        row=next((i for i,v in enumerate(rows,1) if v==run_id),None)
        if row is None: raise RuntimeError('Check log row missing')
        sheet.update(range_name=f'A{row}:J{row}',values=[[run_id,started,datetime.now(KST).isoformat(timespec='seconds'),state,stats['total'] if stats['total'] is not None else '',stats['checked'],stats['created'],stats['ambiguous'],stats['errors'],note]],value_input_option='RAW')

def check(book,key,stats,run_id):
    mh,master=read_rows(book.worksheet('Hospital_Master'))
    if not all(k in mh for k in ('병원품목ID','Hira_코드','Hira_상한금액','사용여부')):
        raise ValueError('Hospital_Master schema mismatch')
    ch,changes=read_rows(book.worksheet('HIRA_Change'))
    if not all(k in ch for k in NEEDED):raise ValueError('HIRA_Change schema mismatch')
    by_code=defaultdict(list)
    for r in master:
        code=(r.get('Hira_코드') or '').upper().strip()
        if re.fullmatch(r'[A-Z0-9-]{4,30}',code) and r.get('사용여부','Y').upper()!='N' and r.get('병원품목ID'):
            by_code[code].append(r)
    stats['total']=len(by_code)
    pending={(r.get('병원품목ID'),r.get('변경항목'),r.get('신규값')) for r in changes if r.get('상태')=='대기'}
    prepared=[];failed=[];ambiguous=[];checked=0; review=[]
    session=requests.Session()
    for code,rows in sorted(by_code.items()):
        try:
            official=fetch_code(code,key,session=session)
            checked+=1
            stats['checked']=checked
            for hospital in rows:
                matched,reason=resolve_record(official,hospital,datetime.now(KST).date())
                if not matched:
                    stats['ambiguous']+=1
                    ambiguous.append(reason)
                    review.append([run_id,hospital.get("병원품목ID",""),code,"확인필요",reason])
                    continue
                old_price=re.sub(r'[\s,₩원]','',tidy(hospital.get('Hira_상한금액')))
                new_price=re.sub(r'[\s,₩원]','',tidy(matched.get('mxUnprc')))
                if not all(re.fullmatch(r'\d+(?:\.\d+)?',v) for v in (old_price,new_price)):
                    stats['ambiguous']+=1
                    ambiguous.append('상한금액 미등록 또는 비교 불가')
                    review.append([run_id,hospital.get('병원품목ID',''),code,'확인필요','병원 상한가 미등록 또는 형식 오류' if not re.fullmatch(r'\d+(?:\.\d+)?',old_price) else '심평원 상한가 미제공 또는 형식 오류'])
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
            stats['errors']+=1
            failed.append(f'{code}: {type(exc).__name__}')
            review.append([run_id,'',code,'조회오류',type(exc).__name__])
        time.sleep(0.25)
    headers=['실행ID','병원품목ID','Hira_코드','구분','사유']
    try:
        detail=book.worksheet('HIRA_Check_Detail')
    except WorksheetNotFound:
        detail=book.add_worksheet(title='HIRA_Check_Detail',rows=1000,cols=len(headers))
    if not detail.row_values(1):
        detail.update(range_name='A1:E1',values=[headers],value_input_option='RAW')
    elif detail.row_values(1)!=headers:
        raise ValueError('HIRA_Check_Detail schema mismatch')
    if review:
        detail.append_rows(review,value_input_option='RAW')
    if prepared:
        book.worksheet('HIRA_Change').append_rows(prepared,value_input_option='RAW')
        stats['created']=len(prepared)
    print(f'checked={checked} of {len(by_code)} codes; pending_created={len(prepared)}; ambiguous={len(ambiguous)}; errors={len(failed)}')
    # Public workflow logs: do not print hospital item IDs or credentials.
    print('Review count:',len(ambiguous),'API error count:',len(failed))
    # Fail workflow visibly if some checks failed. Do not claim an exhaustive success.
    if failed:raise RuntimeError(f'{len(failed)} HIRA API checks failed; retry next run')

if __name__=='__main__':main()
