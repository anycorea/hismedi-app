# -*- coding: utf-8 -*-
"""HISMEDI catalog search and MASTER-authorized registration."""
from pathlib import Path
import re
import sys
import urllib.request
import unicodedata
from datetime import datetime, timezone, timedelta
import pandas as pd
import streamlit as st

BASE = Path(__file__).resolve().parent
CSV = BASE / 'hira_catalog_index.csv'
COLUMNS = ['mcatCd','itmNm','nomNm','unit','mnfEntpNm','impEntpNm','mxUnprc','adtStaDd','adtEndDd','source','kind']
EXTRA = {'slfBrdnRtCzaApvYn':'A','slfBrdnRtCzbApvYn':'B','slfBrdnRtCzeApvYn':'E','slfBrdnRtCzfApvYn':'F','essSelPayDpApvYn':'중복인정'}
RATE_LABELS = {'A':'50','B':'80','E':'90','F':'95'}
GUIDE = '본인부담률 A: 50% / B: 80% / E: 90% / F: 95%\n\n중복인정여부: 급여와 선별급여(50%, 80%, 90%)의 중복인정 여부\n\nY = 해당됨 · N = 해당 안 됨 · — = 원본 미기재 또는 미제공'

def header_key(value):
    return re.sub(r'\s+', '', unicodedata.normalize('NFKC', str(value))).casefold()

def field_aliases(field):
    label = EXTRA[field]
    if label in RATE_LABELS:
        rate = RATE_LABELS[label]
        return [field, f'본인부담률{label}인정여부', f'본인부담률{rate}/100', f'본인부담률{rate}%', label]
    return [field, '중복인정여부', '중복인정']

SEARCH = ['mcatCd','itmNm','nomNm','mnfEntpNm','impEntpNm','kind']
KST = timezone(timedelta(hours=9))

def norm(value):
    return unicodedata.normalize('NFKC', str(value)).casefold()

@st.cache_resource(show_spinner=False)
def load_catalog(path, version):
    df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding='utf-8-sig')
    if not set(COLUMNS).issubset(df.columns) or df.empty:
        raise ValueError('검색 인덱스 구조 오류')
    # Preserve the original shared CSV schema and accept explicitly named future fields.
    for field in EXTRA:
        aliases = {header_key(a) for a in field_aliases(field)}
        existing = next((a for a in df.columns if header_key(a) in aliases), None)
        df[field] = df[existing] if existing else ''
    df = df.drop_duplicates().reset_index(drop=True)
    text = df[SEARCH].agg(' '.join, axis=1).map(norm)
    return df, text

def search(df, text, query):
    mask = pd.Series(True, index=df.index)
    for token in norm(query).split():
        mask &= text.str.contains(token, regex=False, na=False)
    hits = df.loc[mask].copy()
    hits['_exact'] = hits.mcatCd.map(norm).eq(norm(query.strip()))
    return hits.sort_values(['_exact','itmNm','mcatCd','adtStaDd'], ascending=[False,True,True,False]).drop(columns='_exact')

def money(x):
    s = str(x).strip().replace(',','')
    if re.fullmatch(r'\d+(?:\.\d+)?', s):
        whole, dot, frac = s.partition('.')
        return f'{int(whole):,}'+(dot+frac if dot else '')+'원'
    return s if s not in ('','-') else '미기재'

def reset():
    st.session_state['query_input'] = ''
    st.session_state['query'] = ''
    st.session_state['page'] = 0
    st.session_state.pop('official', None)
    st.session_state['selection_epoch'] = st.session_state.get('selection_epoch',0)+1

@st.cache_data(ttl=180, show_spinner=False)
def official(code):
    sys.path.insert(0, str(BASE.parent))
    from hira_sync_core import fetch_code
    return fetch_code(code, str(st.secrets['hira_api']['service_key']).strip())

PORTAL_URL = 'https://biz.hira.or.kr/qyc/infmrm/tretMatCat.ndo'
API_URL = 'https://apis.data.go.kr/B551182/mcatInfoService1.2/getPaymentNonPaymentList1.2'
RS, US, STX, ETX = '\x1e', '\x1f', '\x02', '\x03'

FIELD_NAMES = {
    'rn': '순번', 'mcatCd': '치료재료코드', 'impEntpNm': '수입(판매)업소',
    'adtStaDd': '적용시작일', 'adtEndDd': '적용종료일', 'itmNm': '품목명',
    'nomNm': '규격', 'unit': '단위(원본)', 'mnfEntpNm': '제조회사',
    'matNm': '재질', 'tmcatPayTpCd': '급여구분',
    'sellEptUnprc': '업체판매단가', 'mxUnprc': '상한금액',
    'crspMcatCd': '대응치료재료코드',
    'slfBrdnRtCzaApvYn': '본인부담률 A 인정여부',
    'slfBrdnRtCzbApvYn': '본인부담률 B 인정여부',
    'slfBrdnRtCzeApvYn': '본인부담률 E 인정여부',
    'slfBrdnRtCzfApvYn': '본인부담률 F 인정여부',
    'essSelPayDpApvYn': '중복인정여부',
    'totCnt': '전체건수', 'currentPage': '현재페이지',
    'recordCountPerPage': '페이지당건수',
}
FIELD_ORDER = list(FIELD_NAMES)
MAIN_FIELDS = ['치료재료코드', '품목명', '규격', '단위', '급여구분', '상한금액',
               '제조회사', '수입(판매)업소', '재질', '적용시작일', '적용종료일']
HISTORY_FIELDS = ['치료재료코드', '적용시작일', '적용종료일', '급여구분', '상한금액', '업체판매단가',
                  '품목명', '규격', '단위', '재질', '제조회사', '수입(판매)업소']


def make_request(
    code: str = '',
    item_name: str = '',
    spec_name: str = '',
    maker_name: str = '',
    importer_name: str = '',
    page: int = 1,
    per_page: int = 20,
) -> bytes:
    """치료재료코드 / 품목명 / 규격 / 제조회사 / 수입(판매)업소 조건을 포함한 SSV 요청 생성."""
    names = [
        'mcatCd', 'itmNm', 'nomNm', 'engNm', 'mnfEntpNm', 'impEntpNm',
        'tmcatPayTpCd', 'currentPage', 'recordCountPerPage', 'firstIndex',
        'totCnt', 'rvcCnt', 'addLastIndex',
    ]
    values = [
        code.strip().upper(),
        item_name.strip(),
        spec_name.strip(),
        '',
        maker_name.strip(),
        importer_name.strip(),
        '',
        str(page),
        str(per_page),
        str((page - 1) * per_page),
        '0', '0', '0',
    ]
    return (RS.join([
        'SSV:utf-8',
        'Dataset:dsParam',
        '_RowType_' + US + US.join(f'{name}:STRING(256)' for name in names),
        US.join(['N', *values]),
        '', '',
    ])).encode('utf-8')


def parse_ssv(content: bytes) -> tuple[list[dict[str, str]], dict]:
    raw = content.decode('utf-8-sig', errors='replace')
    if not raw.lstrip().upper().startswith('SSV:'):
        raise ValueError('업무포털에서 SSV가 아닌 응답을 받았습니다.')
    rows: list[dict[str, str]] = []
    meta: dict = {}
    dataset = ''
    fields: list[str] = []
    for token in raw.split(RS):
        token = token.strip('\r\n')
        if not token:
            continue
        if token.startswith('ErrorCode='):
            meta['error_code'] = token.partition('=')[2]
        elif token.startswith('Dataset:'):
            dataset = token.partition(':')[2].strip()
            fields = []
        elif token.startswith('_RowType_'):
            fields = [part.partition(':')[0] for part in token.split(US)[1:]]
        elif dataset == 'dsMain' and fields:
            values = token.split(US)
            if not values or values[0] not in ('N', 'I', 'U'):
                continue
            values = [v.replace(STX, '').replace(ETX, '').strip() for v in values[1:]]
            values.extend([''] * max(0, len(fields) - len(values)))
            item = dict(zip(fields, values))
            if item.get('mcatCd'):
                rows.append(item)
    if rows:
        meta['total'] = _to_int(rows[0].get('totCnt'))
    return rows, meta


def _to_int(value: str | None) -> int | None:
    try:
        return int(str(value))
    except (ValueError, TypeError):
        return None


@st.cache_data(ttl=180, show_spinner=False)
def portal_records(code):
    records=[]
    total=None
    for page in range(1, 27):
        req=urllib.request.Request(PORTAL_URL, data=make_request(code=code,page=page), method='POST', headers={'Content-Type':'text/plain; charset=UTF-8','Accept':'*/*','User-Agent':'HISMEDI-SSV-Connection-Test/1.0'})
        with urllib.request.urlopen(req, timeout=10) as response:
            body=response.read(2_000_001)
        if len(body)>2_000_000: raise ValueError('응답 크기 제한 초과')
        batch,meta=parse_ssv(body)
        if meta.get('error_code') not in (None,'','0'): raise ValueError('업무포털 오류')
        if page==1: total=meta.get('total')
        records.extend(batch)
        if not batch or (total is not None and len(records)>=total) or (total is None and len(batch)<20): break
    complete=(total is not None and len(records)>=total) or (total is None and len(batch)<20)
    return [r for r in records if r.get('mcatCd','').strip().upper()==code.upper()],complete

DETAIL_FIELDS={**FIELD_NAMES, 'unit':'단위','payTpNm':'급여구분명','mdivCd':'중분류코드','mdivCdNm':'중분류명','ldivCd':'대분류코드','ldivCdNm':'대분류명','ldgrpCd':'대분류군코드','ldgrpCdNm':'대분류군명','ntcNo':'고시번호','engNm':'영문명','kind':'급여구분','source':'원본 출처'}
DETAIL_ORDER=['mcatCd','itmNm','nomNm','unit','matNm','mnfEntpNm','impEntpNm','adtStaDd','adtEndDd','tmcatPayTpCd','payTpNm','sellEptUnprc','mxUnprc','crspMcatCd','slfBrdnRtCzaApvYn','slfBrdnRtCzbApvYn','slfBrdnRtCzeApvYn','slfBrdnRtCzfApvYn','essSelPayDpApvYn','kind','source']

def detail_table(records, expected=()):
    keys=list(dict.fromkeys([*expected,*(k for record in records for k in record)]))
    keys=[k for k in DETAIL_ORDER if k in keys]+[k for k in keys if k not in DETAIL_ORDER]
    labels={}
    for k in keys:
        label=DETAIL_FIELDS.get(k,k)
        labels[k]=label if label not in labels.values() else f'{label} ({k})'
    frame=pd.DataFrame([{labels[k]:str(record.get(k,'') or '') if k in record else '미제공' for k in keys} for record in records])
    return frame

def auto_view():
    try:
        headers = st.context.headers
        ua = headers.get('User-Agent', '').lower()
        if headers.get('Sec-CH-UA-Mobile', '') == '?1' or re.search(r'android|iphone|ipad|ipod|mobile|tablet', ua):
            return '카드형'
    except (AttributeError, RuntimeError, KeyError):
        pass
    return '표형'

def reset_page():
    st.session_state['page'] = 0

# OCS completion is an independent audit record, not a hospital DB approval.
OCS_HEADERS=['변경ID','처리일시','처리자','병원품목ID','Hira_코드','기존값','신규값','적용일자']

DETAIL_CONFIRM_HEADERS = ['실행ID', '병원품목ID', 'Hira_코드', '구분', '사유', '확인여부', '확인일시', '확인자']
DETAIL_CONFIRMED_SET = {'확인완료', '완료', 'Y', 'YES', 'TRUE', '1'}

def detail_confirm(target_row_index: int, expected_item_id: str, expected_code: str, expected_reason: str, confirmer: str):
    review_rows.clear()
    if not confirmer.strip():
        raise ValueError('확인자 이름을 입력하세요.')
    ws_detail = review_book().worksheet('HIRA_Check_Detail')
    vals = ws_detail.get_all_values()
    if not vals:
        raise ValueError('HIRA_Check_Detail 시트가 비어 있습니다.')
    headers = [str(h).strip() for h in vals[0]]
    required = ('구분', '사유', '확인여부', '확인일시', '확인자')
    if any(col not in headers for col in required):
        raise ValueError('HIRA_Check_Detail에 확인여부·확인일시·확인자 컬럼이 없습니다.')
    if target_row_index < 2 or target_row_index > len(vals):
        raise ValueError('대상 행 위치가 변경되었습니다. 다시 조회하세요.')
    row_vals = vals[target_row_index - 1]
    rec = {h: (str(row_vals[i]).strip() if i < len(row_vals) else '') for i, h in enumerate(headers) if h}
    if (
        rec.get('구분', '') != '확인필요'
        or rec.get('병원품목ID', '') != expected_item_id
        or rec.get('Hira_코드', '').strip().upper() != expected_code.strip().upper()
        or rec.get('사유', '') != expected_reason
    ):
        raise ValueError('대상 항목 정보가 변경되었습니다. 다시 조회하세요.')
    if rec.get('확인여부', '').strip().upper() in DETAIL_CONFIRMED_SET:
        return
    stamp = datetime.now(KST).isoformat(timespec='seconds')
    updates = []
    for col_name, val in (('확인여부', '확인완료'), ('확인일시', stamp), ('확인자', confirmer.strip())):
        col_idx = headers.index(col_name) + 1
        col_letters = ''
        n = col_idx
        while n:
            n, rem = divmod(n - 1, 26)
            col_letters = chr(65 + rem) + col_letters
        updates.append({'range': f'{col_letters}{target_row_index}', 'values': [[val]]})
    ws_detail.batch_update(updates, value_input_option='RAW')
    review_rows.clear()

@st.cache_resource(show_spinner=False)
def review_book():
    import gspread
    from google.oauth2.service_account import Credentials
    cred=Credentials.from_service_account_info(dict(st.secrets['gcp_service_account']),scopes=['https://www.googleapis.com/auth/spreadsheets'])
    return gspread.authorize(cred).open_by_key(str(st.secrets['treatments']['spreadsheet_id']).strip())

@st.cache_data(ttl=35, show_spinner=False)
def review_rows(name, optional=False):
    from gspread.exceptions import WorksheetNotFound
    try:
        vals=review_book().worksheet(name).get_all_values()
    except WorksheetNotFound:
        if optional: return []
        raise
    if not vals: return []
    return [dict(zip(vals[0],row+['']*max(0,len(vals[0])-len(row)))) for row in vals[1:] if any(row)]

def review_metric(col,label,value):
    from html import escape
    col.markdown(f'<div style="text-align:center;padding:0"><div style="font-size:.85rem">{escape(label)}</div><div style="font-size:1.3rem;font-weight:700">{escape(str(value))}</div></div>',unsafe_allow_html=True)

def ocs_complete(target,operator):
    from gspread.exceptions import WorksheetNotFound
    review_rows.clear()
    if not operator.strip(): raise ValueError('처리자 이름을 입력하세요.')
    current=next((r for r in review_rows('HIRA_Change') if r.get('변경ID')==target.get('변경ID')),None)
    keys=('병원품목ID','Hira_코드','기존값','신규값','적용일자','변경항목','상태')
    if not current or any(current.get(k)!=target.get(k) for k in keys) or current.get('상태') not in ('대기','승인') or current.get('변경항목')!='Hira_상한금액':
        raise ValueError('변경 상태가 달라졌습니다. 다시 조회하세요.')
    if any(r.get('변경ID')==current['변경ID'] for r in review_rows('HIRA_OCS_Log',True)):
        return
    # Recheck live price and matching record before recording completion.
    sys.path.insert(0,str(BASE.parent))
    from hira_sync_core import fetch_code, resolve_record, iso_date
    from decimal import Decimal
    hospital=next((r for r in review_rows('Hospital_Master') if r.get('병원품목ID')==current['병원품목ID']),None)
    if not hospital or hospital.get('사용여부','Y').upper()=='N' or hospital.get('Hira_코드','').strip().upper()!=current['Hira_코드'].upper():
        raise ValueError('병원 품목 또는 코드가 변경되었습니다.')
    records=fetch_code(current['Hira_코드'],str(st.secrets['hira_api']['service_key']).strip())
    matched,reason=resolve_record(records,hospital,datetime.now(KST).date())
    if not matched: raise ValueError('최신 공식정보 확인 필요: '+reason)
    def amount(v): return Decimal(re.sub(r'[\s,₩원]','',str(v)))
    if amount(matched.get('mxUnprc',''))!=amount(current['신규값']) or iso_date(matched.get('adtStaDd'))!=iso_date(current['적용일자']):
        raise ValueError('최신 상한가 또는 적용일이 달라졌습니다. 재검토하세요.')
    book=review_book()
    try: sheet=book.worksheet('HIRA_OCS_Log')
    except WorksheetNotFound: sheet=book.add_worksheet(title='HIRA_OCS_Log',rows=1000,cols=len(OCS_HEADERS))
    if not sheet.row_values(1): sheet.update(range_name='A1:H1',values=[OCS_HEADERS],value_input_option='RAW')
    elif sheet.row_values(1)!=OCS_HEADERS: raise ValueError('OCS 처리이력 시트 구조 오류')
    if current['변경ID'] not in sheet.col_values(1):
        sheet.append_row([current['변경ID'],datetime.now(KST).isoformat(timespec='seconds'),operator.strip(),*[current.get(k,'') for k in OCS_HEADERS[3:]]],value_input_option='RAW')
    review_rows.clear()

def render_review():
    # Deployment gate: enable only after restricting Streamlit viewer access.
    if st.secrets.get('review',{}).get('enabled',False) is not True:
        st.info('심사팀 전용 접근 설정 후 변경관리 기능을 활성화하세요.')
        return
    try:
        logs=review_rows('HIRA_Check_Log',True)
        changes=review_rows('HIRA_Change')
        master={r['병원품목ID']:r for r in review_rows('Hospital_Master') if r.get('병원품목ID')}
        completed={r['변경ID']:r for r in review_rows('HIRA_OCS_Log',True) if r.get('변경ID')}
        details=review_rows('HIRA_Check_Detail',True)
    except Exception:
        st.error('병원 자료 연결 실패. Streamlit Secrets 및 시트 공유 권한을 확인하세요.')
        return
    def view(r):
        m=master.get(r.get('병원품목ID'),{})
        return {'품명':m.get('관리품명',''), '규격':m.get('관리규격',''),'수가코드':m.get('OCS_수가코드',''),'표준코드':m.get('OCS_표준코드',''),'심평원 코드':r.get('Hira_코드',''),'기존 상한가':money(r.get('기존값','')),'변경 상한가':money(r.get('신규값','')),'적용일':r.get('적용일자',''),'병원 DB 상태':r.get('상태','')}
    changes=[r for r in changes if r.get('변경항목')=='Hira_상한금액']
    if logs:
        last=logs[-1]

        stamp=last.get('종료일시') or last.get('시작일시','')
        try: fresh=0 <= (datetime.now(KST)-datetime.fromisoformat(stamp)).total_seconds() <= 26*3600
        except (TypeError,ValueError): fresh=False
        if not fresh or last.get('상태') not in ('완료','확인필요'):
            status_text='자동점검 상태: '+last.get('상태','미확인')+(' · 최신 기록 확인 필요' if not fresh else '')
        elif last.get('상태')=='확인필요':
            status_text='자동점검 완료 · 확인 필요 품목은 아래 변경관리에서 확인하세요.'
        else:
            status_text='자동점검 정상 완료'
        from html import escape
        st.markdown('<div class="hira-review-stats"><div class="hira-review-time">'
                    '<strong>최근 점검: '+escape(stamp.replace('T',' ')[:19] or '미확인')+'</strong>'
                    '<span>'+escape(status_text)+'</span></div>'+''.join(
                    '<div class="hira-review-metric"><span>'+escape(label)+'</span><b>'+escape(str(value))+'</b></div>'
                    for label,value in [('점검 코드',f"{last.get('점검코드') or '—'} / {last.get('대상코드') or '—'}"),('상한가 변경',last.get('신규승인대기') or '—'),('확인 필요',last.get('확인필요') or '—'),('조회 오류',last.get('조회오류') or '—')])+'</div>',unsafe_allow_html=True)
    else: st.info('자동점검 기록이 없습니다.')
    pending=[r for r in changes if r.get('상태') in ('대기','승인') and r.get('변경ID') not in completed]
    review_count = last.get('확인필요','') if logs else ''
    review_count = f'{int(review_count):,}' if str(review_count).isdigit() else '—'
    with st.expander(f'상한가 변경관리(확인필요 {review_count}건)', expanded=False):
        st.markdown(f'**OCS 미처리 {len(pending):,}건**')
        if pending:
            # Explicit selection; no automatic writes from row clicks.
            event=st.dataframe(pd.DataFrame([view(r) for r in pending]),hide_index=True,use_container_width=True,on_select='rerun',selection_mode='single-row',key='ocs_pending_'+__import__('hashlib').sha256('|'.join(r['변경ID'] for r in pending).encode()).hexdigest()[:16])
            if event.selection.rows:
                r=pending[event.selection.rows[0]]
                with st.form('ocs_done_'+r['변경ID']):
                    st.caption('OCS에서 직접 수정한 뒤에만 완료를 기록하세요. 병원 관리 DB는 수정되지 않습니다.')
                    operator=st.text_input('처리자 이름 (본인 입력)')
                    confirm=st.checkbox('OCS의 품목·규격·상한가·적용일을 확인하고 수정했습니다.')
                    if st.form_submit_button('OCS 수정완료 기록',type='primary'):
                        if not confirm: st.warning('실제 OCS 수정 확인이 필요합니다.')
                        else:
                            try: ocs_complete(r,operator)
                            except ValueError as exc: st.error(str(exc))
                            except Exception: st.error('처리 기록 저장 또는 공식정보 조회 실패. 다시 확인하세요.')
                            else: st.rerun()
        else: st.caption('OCS 미처리 변경 내역이 없습니다.')
        st.markdown('**확인 필요 품목 (미확인)**')
        raw_detail_vals = review_book().worksheet('HIRA_Check_Detail').get_all_values()
        d_headers = [str(h).strip() for h in raw_detail_vals[0]] if raw_detail_vals else []
        unconfirmed_items = []
        for idx, r_vals in enumerate(raw_detail_vals[1:], start=2):
            if not any(str(x).strip() for x in r_vals):
                continue
            item = {h: (str(r_vals[i]).strip() if i < len(r_vals) else '') for i, h in enumerate(d_headers) if h}
            if item.get('구분') == '확인필요' and item.get('확인여부', '').strip().upper() not in DETAIL_CONFIRMED_SET:
                item['_row'] = idx
                unconfirmed_items.append(item)
        if unconfirmed_items:
            st.dataframe(
                pd.DataFrame([
                    {
                        '품명': master.get(r.get('병원품목ID'), {}).get('관리품명', ''),
                        '규격': master.get(r.get('병원품목ID'), {}).get('관리규격', ''),
                        '병원품목ID': r.get('병원품목ID', ''),
                        '심평원 코드': r.get('Hira_코드', ''),
                        '사유': r.get('사유', ''),
                    }
                    for r in unconfirmed_items
                ]),
                hide_index=True,
                use_container_width=True,
            )
            pick_idx = st.selectbox(
                '확인완료 처리할 항목 선택',
                range(len(unconfirmed_items)),
                format_func=lambda j: f"{unconfirmed_items[j].get('병원품목ID', '')} | {unconfirmed_items[j].get('Hira_코드', '')} | {unconfirmed_items[j].get('사유', '')}",
                key='detail_confirm_pick',
            )
            chosen_d = unconfirmed_items[pick_idx]
            with st.form(f"detail_confirm_form_{chosen_d['_row']}"):
                confirmer = st.text_input('확인자 이름 (본인 입력)')
                checked_d = st.checkbox('해당 내역을 확인했으며 다음 자동점검부터 미확인 대상에서 제외합니다.')
                if st.form_submit_button('확인완료 저장', type='primary'):
                    if not checked_d:
                        st.warning('확인 체크박스를 선택하세요.')
                    else:
                        try:
                            detail_confirm(
                                chosen_d['_row'],
                                chosen_d.get('병원품목ID', ''),
                                chosen_d.get('Hira_코드', ''),
                                chosen_d.get('사유', ''),
                                confirmer,
                            )
                        except ValueError as exc:
                            st.error(str(exc))
                        except Exception:
                            st.error('확인완료 저장 중 오류가 발생했습니다.')
                        else:
                            st.success('확인완료가 기록되었습니다.')
                            st.rerun()
        else:
            st.caption('미확인 확인필요 항목이 없습니다.')

        st.markdown('**확인완료 이력**')
        confirmed_items = []
        for idx, r_vals in enumerate(raw_detail_vals[1:], start=2):
            if not any(str(x).strip() for x in r_vals):
                continue
            item = {h: (str(r_vals[i]).strip() if i < len(r_vals) else '') for i, h in enumerate(d_headers) if h}
            if item.get('확인여부', '').strip().upper() in DETAIL_CONFIRMED_SET:
                confirmed_items.append(item)
        if confirmed_items:
            period_choice = st.selectbox(
                '확인완료 이력 조회 기간',
                ['최근 7일', '최근 30일', '전체'],
                index=0,
                key='detail_confirmed_period',
            )
            cutoff_days = {'최근 7일': 7, '최근 30일': 30}.get(period_choice)
            filtered_confirmed = []
            for item in confirmed_items:
                stamp_str = item.get('확인일시', '').strip()
                if cutoff_days is not None:
                    try:
                        dt = datetime.fromisoformat(stamp_str)
                        if dt.tzinfo is None:
                            dt = dt.replace(tzinfo=KST)
                        if (datetime.now(KST) - dt).total_seconds() > cutoff_days * 86400:
                            continue
                    except (TypeError, ValueError):
                        continue
                filtered_confirmed.append(item)
            filtered_confirmed.sort(key=lambda x: x.get('확인일시', ''), reverse=True)
            if filtered_confirmed:
                st.dataframe(
                    pd.DataFrame([
                        {
                            '확인일시': r.get('확인일시', ''),
                            '확인자': r.get('확인자', ''),
                            '품목ID': r.get('병원품목ID', ''),
                            '품명': master.get(r.get('병원품목ID'), {}).get('관리품명', ''),
                            '규격': master.get(r.get('병원품목ID'), {}).get('관리규격', ''),
                            '심평원 코드': r.get('Hira_코드', ''),
                            '구분': r.get('구분', ''),
                            '사유': r.get('사유', ''),
                        }
                        for r in filtered_confirmed
                    ]),
                    hide_index=True,
                    use_container_width=True,
                )
            else:
                st.caption(f'{period_choice} 내 확인완료 이력이 없습니다.')
        else:
            st.caption('확인완료 이력이 없습니다.')

        st.caption('OCS 수정완료와 material의 병원 DB 승인은 별도입니다. 동일 변경ID는 OCS 미처리 목록에서 제외됩니다.')
    with st.expander(f'OCS 처리이력 · {len(completed):,}건', expanded=False):
        by_id={r.get('변경ID'):r for r in changes}
        rows=[]
        for cid,rec in sorted(completed.items(),key=lambda x:x[1].get('처리일시',''),reverse=True):
            rows.append({**view({**rec,'상태':by_id.get(cid,{}).get('상태','미확인')}),'처리자(입력)':rec.get('처리자',''),'처리일시':rec.get('처리일시','')})
        if rows: st.dataframe(pd.DataFrame(rows),hide_index=True,use_container_width=True)
        else: st.info('OCS 수정완료 기록이 없습니다.')

def safe_str(v): return "" if v is None else str(v).strip()

def posint(v, allow_zero=False):
    try:
        x=int(safe_str(v).replace(',',''))
        if str(x)!=safe_str(v).replace(',',''): raise ValueError()
    except Exception: raise ValueError('수량은 정수여야 합니다.')
    if x<(0 if allow_zero else 1) or x>100000000: raise ValueError('수량 범위를 확인하세요.')
    return x

def pack_details(row, *, strict=False):
    """Return (ordering/pack unit, inventory unit, units per pack).

    Legacy single-unit items default 1:1; BOX/PACK without a verified factor are never
    silently interpreted as EA.
    """
    unit=safe_str(row.get('관리단위','')).upper().strip()
    raw=safe_str(row.get('관리단위당수량','')).strip()
    factor=posint(raw) if raw else 1
    base=infer_inventory_unit(unit, row.get('재고기준단위',''), factor)
    if unit in ('BOX','PACK','SET','KIT','ROLL','BAG','CASE') and not raw and (strict or base!=unit):
        raise ValueError('포장단위 품목은 관리단위당수량(예: 1 BOX=20 EA)을 입력해야 합니다.')
    if factor>1 and (not base or base==unit):
        raise ValueError('환산수량이 1보다 크면 재고기준단위(EA 등)를 관리단위와 다르게 지정해야 합니다.')
    if unit==base and factor!=1:
        raise ValueError('관리단위와 재고기준단위가 같으면 환산수량은 1이어야 합니다.')
    return unit,base,factor

def infer_inventory_unit(unit: str, existing_base: str = "", factor: int = 1) -> str:
    """Keep established inventory units. New boxed items use EA as the counting unit.

    Non-box composite units must not be guessed to be EA when factor > 1.
    """
    unit = safe_str(unit).upper().strip()
    existing_base = safe_str(existing_base).upper().strip()
    if not unit:
        return ""
    if existing_base and existing_base != unit:
        return existing_base
    if existing_base == unit and factor == 1:
        return existing_base
    if unit in ("BOX", "PACK", "BAG", "CASE"):
        return "EA"
    if factor > 1:
        raise ValueError('이 품목은 낱개 기준단위가 불명확합니다. 기존 데이터 확인 후 환산수량을 설정해 주세요.')
    return existing_base or unit

def normalize(s):
    s=safe_str(s).casefold().replace('㎖','ml').replace('cc','ml')
    return re.sub(r'[^a-z0-9가-힣]','',s)

ALL_DEPT_TAGS = {'전부서','전체부서','모든부서','전체'}
ALL_SPEC_TAGS = {'전규격','전체규격','모든규격'}

def department_tags(value):
    return {x.strip() for x in re.split(r'[,，;\n]', safe_str(value)) if x.strip()}

def all_departments(value):
    return bool({normalize(x) for x in department_tags(value)} & ALL_DEPT_TAGS)

def item_used_in(row, names, groups=()):
    tags=department_tags(row.get('부서명'))
    return all_departments(row.get('부서명')) or bool(tags & (set(names)|set(groups)))

def canonical_departments(values):
    return '전부서' if all_departments(', '.join(values)) else ', '.join(values)

def all_specs(value):
    return normalize(value) in ALL_SPEC_TAGS

def next_id(rows):
    numbers=[int(r['병원품목ID'][1:]) for r in rows if re.fullmatch(r'H\d+',r.get('병원품목ID',''))]
    return 'H'+str(max(numbers,default=0)+1).zfill(4)

def hira_value(raw, names):
    for name in names:
        value=safe_str(raw.get(name,''))
        if value:return value
    return ''

def hira_normalized_date(value):
    value=safe_str(value)
    return f'{value[:4]}-{value[4:6]}-{value[6:]}' if re.fullmatch(r'\d{8}',value) else value

def hira_official_fields(raw):
    return {key: (hira_normalized_date(hira_value(raw,names)) if '일자' in key else hira_value(raw,names))
        for key,names in HIRA_API_TO_LOCAL.items()}

HIRA_API_TO_LOCAL = {
    'Hira_코드': ('mcatCd',),
    'Hira_품명': ('itmNm',),
    'Hira_규격': ('nomNm',),
    'Hira_단위': ('unit',),
    'Hira_상한금액': ('mxUnprc',),
    'Hira_제조회사': ('mnfEntpNm',),
    'Hira_제조수입업소': ('impEntpNm',),
    'Hira_중분류': ('mdivCdNm',),
    'Hira_중분류코드': ('mdivCd',),
    'Hira_구분': ('payTpNm','tmcatPayTpCd'),
    'Hira_재질': ('matNm',),
    'Hira_적용일자': ('adtStaDd',),
    'Hira_종료일자': ('adtEndDd',),
}

def verified_index_selection(chosen, official_records):
    """Only use a currently effective authoritative row matched to chosen code/spec/product."""
    import datetime as _dt
    today=datetime.now(KST).date().isoformat()
    def standard(v):return re.sub(r'[^a-z0-9가-힣]','',safe_str(v).casefold())
    wanted_code=safe_str(chosen.get('mcatCd')).upper()
    wanted_name=standard(chosen.get('itmNm'))
    wanted_spec=standard(chosen.get('nomNm'))
    wanted_maker=standard(chosen.get('mnfEntpNm'))
    options=[]
    for r in official_records:
        if safe_str(r.get('mcatCd')).upper()!=wanted_code:continue
        start=hira_normalized_date(r.get('adtStaDd',''))
        end=hira_normalized_date(r.get('adtEndDd',''))
        if start and start>today:continue
        if end and not end.startswith('9999') and end<today:continue
        if standard(r.get('itmNm'))!=wanted_name:continue
        # Both '전규격' and concrete specs must match the selected row rather than guessed conversion.
        if standard(r.get('nomNm'))!=wanted_spec:continue
        if wanted_maker and standard(r.get('mnfEntpNm')) != wanted_maker:continue
        options.append(r)
    unique={tuple(safe_str(r.get(k)) for k in ('mcatCd','itmNm','nomNm','mnfEntpNm','adtStaDd','adtEndDd','mxUnprc')):r for r in options}
    if len(unique)!=1:
        raise ValueError(f'현행 공식자료에서 동일 품명·규격의 확정 기록 {len(unique)}건. 자동연결하지 않고 검토가 필요합니다.')
    return next(iter(unique.values()))


def registration_rows(name):
    values=review_book().worksheet(name).get_all_values()
    if not values: raise ValueError('시트 헤더를 확인하세요.')
    headers=[safe_str(x) for x in values[0]]
    if len([x for x in headers if x])!=len(set(x for x in headers if x)):
        raise ValueError('시트 헤더가 중복되어 있습니다.')
    return headers,[{h:safe_str(row[i]) if i<len(row) else '' for i,h in enumerate(headers) if h} for row in values[1:] if any(row)]


def registration_master(eid,pin):
    import hashlib,hmac,time
    if time.time()<st.session_state.get('reg_lock_until',0):
        raise ValueError('인증 시도가 많습니다. 15분 후 다시 시도하세요.')
    _,users=registration_rows('Emp')
    user=next((r for r in users if r.get('사번')==eid and r.get('권한','').upper()=='MASTER' and r.get('사용여부','Y').upper()!='N' and r.get('변경필요','').upper()!='Y'),None)
    ok=False
    if user and re.fullmatch(r'\d{6,12}',pin):
        try:
            digest=hashlib.pbkdf2_hmac('sha256',pin.encode(),bytes.fromhex(user.get('PIN솔트','')),260000)
            ok=hmac.compare_digest(digest,bytes.fromhex(user.get('PIN해시','')))
        except (ValueError,TypeError): pass
    if not ok:
        count=st.session_state.get('reg_failures',0)+1
        st.session_state['reg_failures']=count
        if count>=5:
            st.session_state['reg_lock_until']=time.time()+900
            st.session_state['reg_failures']=0
        raise ValueError('MASTER 사번·PIN 또는 계정 상태를 확인하세요.')
    st.session_state['reg_failures']=0
    return user


def registration_candidates(rows, selected, fields=None):
    """Candidate search is advisory; include inactive items and shared codes."""
    from difflib import SequenceMatcher
    fields=fields or {}
    code=safe_str(selected.get('mcatCd')).upper()
    ocs=safe_str(fields.get('OCS_수가코드')).upper()
    standard=safe_str(fields.get('OCS_표준코드')).upper()
    names={normalize(x) for x in (selected.get('itmNm'),fields.get('관리품명'),fields.get('업체_제품명')) if normalize(x)}
    spec=normalize(fields.get('관리규격') or selected.get('nomNm'))
    official_spec=normalize(selected.get('nomNm'))
    maker=normalize(selected.get('mnfEntpNm'))
    out=[]
    for row in rows:
        reasons=[]; score=0
        same_code=bool(code and code==safe_str(row.get('Hira_코드')).upper())
        same_ocs=bool(ocs and ocs==safe_str(row.get('OCS_수가코드')).upper())
        same_standard=bool((standard or code) and safe_str(row.get('OCS_표준코드')).upper() in {standard,code}-{''})
        same_spec=bool(spec and spec==normalize(row.get('관리규격')))
        overlap=not same_spec and (all_specs(spec) or all_specs(row.get('관리규격')))
        same_name=bool(normalize(fields.get('관리품명')) and normalize(fields.get('관리품명'))==normalize(row.get('관리품명')))
        if same_ocs: reasons.append('동일 OCS 수가코드'); score+=100
        if same_code: reasons.append('동일 심평원 코드'); score+=70
        if same_standard: reasons.append('동일 표준코드'); score+=55
        if same_name and same_spec: reasons.append('동일 관리품명·규격'); score+=90
        row_names={normalize(row.get(k)) for k in ('관리품명','OCS_한글명','OCS_영문명','Hira_품명','업체_제품명') if normalize(row.get(k))}
        if names & row_names: reasons.append('동일 품명'); score+=40
        elif any(min(len(a),len(b))>=4 and (a in b or b in a or SequenceMatcher(None,a,b,autojunk=False).ratio()>=.72) for a in names for b in row_names):
            reasons.append('유사 품명'); score+=20
        if not reasons: continue
        if same_spec: reasons.append('관리규격 동일'); score+=12
        elif overlap: reasons.append('전규격 포함 · 규격 범위 중복 가능'); score+=10
        elif spec and row.get('관리규격'): reasons.append('관리규격 상이')
        if official_spec and official_spec==normalize(row.get('Hira_규격')): score+=5
        if maker and maker==normalize(row.get('Hira_제조회사')): reasons.append('제조사 동일'); score+=5
        out.append((score,row,reasons,same_ocs,same_name and same_spec))
    return sorted(out,key=lambda x:(-x[0],x[1].get('병원품목ID','')))


def comparison_signature(candidates):
    import hashlib, json
    keys=('병원품목ID','관리품명','관리규격','관리단위','관리단위당수량','Hira_코드','Hira_상한금액','OCS_수가코드','OCS_표준코드','사용여부','Hira_품명','Hira_제조회사')
    return hashlib.sha256(json.dumps([(tuple(r.get(k,'') for k in keys),why) for _,r,why,_,_ in candidates],ensure_ascii=False).encode()).hexdigest()


def official_registration_details(selected):
    """Display supplementary portal fields only for the same effective record."""
    try:
        rows,complete=portal_records(selected['mcatCd'])
        fields=('mcatCd','itmNm','nomNm','mnfEntpNm','adtStaDd','adtEndDd')
        def identity(r):
            return tuple(hira_normalized_date(r.get(k)) if k.startswith('adt') else norm(safe_str(r.get(k))) for k in fields)
        def price(r):
            from decimal import Decimal
            try: return Decimal(safe_str(r.get('mxUnprc')).replace(',',''))
            except Exception: return safe_str(r.get('mxUnprc'))
        matches=[r for r in rows if identity(r)==identity(selected) and price(r)==price(selected)]
        unique={tuple(sorted(r.items())):r for r in matches}
        if len(unique)==1:
            return {**selected,**next(iter(unique.values()))}, '공식 OpenAPI + 동일 적용기록 업무포털',complete
    except Exception:
        pass
    return selected,'공식 OpenAPI · 업무포털 추가 항목 일치 확인 불가',False


def save_registration(fields, chosen, eid, pin, *, force=False, reason='', reviewed_signature=''):
    if st.secrets.get('review',{}).get('enabled',False) is not True:
        raise ValueError('변경관리 기능이 비활성화되어 있습니다.')
    registration_master(eid,pin)
    sys.path.insert(0,str(BASE.parent))
    from hira_sync_core import fetch_code
    fields=dict(fields)
    live={}
    official_fields={}
    if chosen:
        live=verified_index_selection(chosen,fetch_code(chosen['mcatCd'],str(st.secrets['hira_api']['service_key']).strip()))
        official_fields=hira_official_fields(live)
        if not all(official_fields.get(k) for k in ('Hira_코드','Hira_품명','Hira_적용일자')):
            raise ValueError('공식정보 필수 항목을 확인할 수 없습니다.')
        previous=hira_official_fields(chosen)
        if any(official_fields.get(k)!=previous.get(k) for k in ('Hira_상한금액','Hira_적용일자','Hira_종료일자','Hira_구분','Hira_단위')):
            raise ValueError('공식정보가 변경되었습니다. 최신 공식정보 확인 후 다시 검토하세요.')
    else:
        fields['Hira_코드']=''
    headers,rows=registration_rows('Hospital_Master')
    required={'병원품목ID','관리품명','관리규격','관리단위','관리단위당수량','사용여부','Hira_코드','Hira_상한금액','OCS_수가코드','OCS_표준코드','대분류','중분류'}
    if not required.issubset(headers): raise ValueError('Hospital_Master 필수 헤더를 확인하세요.')
    if not safe_str(fields.get('관리품명')): raise ValueError('관리품명(OCS 품명)을 입력하세요.')
    if fields.get('관리단위'): pack_details(fields,strict=True)
    elif str(fields.get('관리단위당수량','1'))!='1' or fields.get('재고기준단위'): raise ValueError('관리단위 없이 포장환산을 지정할 수 없습니다.')
    candidates=registration_candidates(rows,live,fields)
    if comparison_signature(candidates)!=reviewed_signature:
        raise ValueError('기존 등록품목 목록이 변경되었습니다. 비교표를 다시 확인하세요.')
    if any(x[3] for x in candidates):
        raise ValueError('동일 OCS 수가코드가 이미 등록되어 있습니다. 신규 수가코드를 입력하세요.')
    if any(x[4] for x in candidates) and not force:
        raise ValueError('동일 관리품명·규격이 있습니다. 신규등록이 필요하면 강제등록을 선택하세요.')
    if force and (not reason.strip() or '비고' not in headers):
        raise ValueError('강제등록 사유 및 Hospital_Master 비고 컬럼을 확인하세요.')
    if force:
        fields={**fields,'비고':(fields.get('비고','')+' | ' if fields.get('비고') else '')+'[강제등록] '+reason.strip()}
    stamp=datetime.now(KST).isoformat(timespec='seconds')
    iid=next_id(rows)
    fields={**fields,**official_fields,'병원품목ID':iid,'OCS_한글명':fields['관리품명'],'등록자':eid,'수정자':eid,'등록일':stamp,'수정일':stamp}
    review_book().worksheet('Hospital_Master').append_row([safe_str(fields.get(h,'')) for h in headers],value_input_option='RAW')
    review_rows.clear()
    return iid


def render_registration_search(direct=False):
    with st.form('reg_search'):
        a,b=st.columns([5,1],vertical_alignment='bottom')
        q=a.text_input('심평원 품목 검색',placeholder='품명 · 규격 · 코드 · 업체명',key='reg_query')
        go=b.form_submit_button('검색',type='primary',use_container_width=True)
    if go:
        st.session_state.pop('reg_selected',None)
        st.session_state['reg_hits']=[]
        if len(q.strip())<2: st.warning('검색어는 2글자 이상 입력하세요.')
        else:
            try:
                if direct:
                    code=q.strip().upper()
                    if not re.fullmatch(r'[A-Z0-9-]{4,30}',code): raise ValueError('심평원 코드 형식을 확인하세요.')
                    today=datetime.now(KST).date().isoformat()
                    hits=[r for r in official(code) if safe_str(r.get('mcatCd')).upper()==code and (not r.get('adtStaDd') or hira_normalized_date(r.get('adtStaDd'))<=today) and (not r.get('adtEndDd') or hira_normalized_date(r.get('adtEndDd'))>=today)]
                    st.session_state['reg_hits']=hits[:100]
                    st.session_state['reg_total']=len(hits)
                else:
                    data,index=load_catalog(str(CSV),CSV.stat().st_mtime_ns)
                    hits=search(data,index,q.strip())
                    st.session_state['reg_hits']=hits.head(100).to_dict('records')
                    st.session_state['reg_total']=len(hits)
            except ValueError as exc: st.warning(str(exc))
            except Exception: st.error('심평원 검색에 실패했습니다. 검색 조건 또는 연결 상태를 확인하세요.')
    hits=st.session_state.get('reg_hits',[])
    if hits:
        st.caption(f"검색 결과 {st.session_state.get('reg_total',len(hits)):,}건 · 최대 100건 표시")
        ix=st.selectbox('등록할 심평원 품목',range(len(hits)),format_func=lambda i:f"{hits[i].get('mcatCd','')} | {hits[i].get('itmNm','')} | {hits[i].get('nomNm','')} | {hits[i].get('mnfEntpNm','')}",index=0 if len(hits)==1 else None,key='reg_pick_'+__import__('hashlib').sha256(str(hits).encode()).hexdigest()[:12])
        if ix is not None and st.button('최신 공식정보 확인 후 적용',type='primary'):
            st.session_state.pop('reg_selected',None)
            try:
                selected=verified_index_selection(hits[ix],official(hits[ix]['mcatCd']))
                st.session_state['reg_selected']=selected
                st.session_state['reg_revision']=st.session_state.get('reg_revision',0)+1
            except Exception: st.error('현행 공식정보를 확정할 수 없습니다. 품명·규격·제조사 및 적용일을 확인하세요.')
    elif go: st.info('검색 결과가 없습니다.')

def render_registration_official(selected):
    st.markdown('#### ① 심평원 최신 공식정보')
    details,source,complete=official_registration_details(selected)
    st.caption(source)
    full=detail_table([details],tuple(EXTRA))
    st.dataframe(pd.DataFrame({'항목':full.columns,'조회값':full.iloc[0].values}),hide_index=True,use_container_width=True,height=300)
    st.caption('A=50% · B=80% · E=90% · F=95% · Y=해당 · N=해당 안 됨 · 공란/미제공=미확인')

@st.dialog('OCS 신규등록',width='large')
def registration_dialog():
    if st.secrets.get("review",{}).get("enabled",False) is not True:
        st.info("변경관리 기능이 비활성화되어 있습니다."); return
    st.caption('심평원 공식정보 확인 → 병원 기존품목 비교 → 신규등록')
    st.caption('실제 OCS 프로그램은 수정하지 않으며 Hospital_Master에 신규 행을 추가합니다.')
    a,b=st.columns([1,1.6])
    manual=a.checkbox('심평원 코드 없는 품목 등록',key='reg_manual')
    direct=b.checkbox('심평원 코드 직접 조회 (색인에 없는 신규품목 포함)',key='reg_direct',disabled=manual)
    mode=(manual,direct)
    if st.session_state.get('reg_mode')!=mode:
        if st.session_state.get('reg_mode') is not None:
            for k in ('reg_selected','reg_hits','reg_total'): st.session_state.pop(k,None)
            st.session_state['reg_revision']=st.session_state.get('reg_revision',0)+1
        st.session_state['reg_mode']=mode
    if not manual:
        render_registration_search(direct)
    selected={} if manual else st.session_state.get('reg_selected')
    if selected is None: return
    rev=st.session_state.get('reg_revision',0)
    def key(n): return f'reg_{rev}_{int(manual)}_{n}'
    if not manual:
        render_registration_official(selected)
    else: st.caption('심평원 공식정보 없이 병원 관리품목으로 등록합니다.')
    try:
        headers,rows=registration_rows('Hospital_Master')
    except Exception:
        st.error('병원 기존품목을 읽지 못했습니다. 신규등록을 중단합니다.');return
    # Inputs outside form so the comparison updates when the name/spec/code changes.
    st.markdown('#### ② 병원 등록정보 입력')
    a,b,c=st.columns(3)
    name=a.text_input('관리품명 (OCS 품명) *',key=key('name'))
    spec=b.text_input('관리규격 (선택)',value=selected.get('nomNm',''),placeholder='예: 10ml, 전규격',key=key('spec'))
    unit=c.text_input('관리단위 (선택)',value=selected.get('unit') or 'EA',placeholder='EA, BOX, PACK, SET 등',key=key('unit'))
    if not unit.strip(): st.caption('관리단위 미설정 시 등록은 가능하나 신청·재고처리 전에 설정해야 합니다.')
    a,b=st.columns(2)
    factor=a.number_input('관리단위당 수량',1,100000000,1,key=key('factor'))
    base=b.text_input('재고기준단위 (선택)',key=key('base'),help='BOX/PACK은 EA로 자동 환산. 기타 복합 단위는 직접 확인하세요.')
    a,b,c=st.columns(3)
    major=a.text_input('대분류',key=key('major'));middle=b.text_input('중분류',key=key('middle'));enabled=c.selectbox('사용여부',['Y','N'],key=key('enabled'))
    a,b=st.columns(2)
    ocs=a.text_input('OCS 수가코드 (선택)',key=key('ocs')); standard=b.text_input('OCS 표준코드',key=key('standard'))
    vendor=st.text_input('업체 제품명',key=key('vendor'));note=st.text_input('비고',key=key('note'))
    deps=canonical_departments(st.multiselect('주요 사용부서 (선택)', ['전부서']+sorted({r['부서명'] for r in registration_rows('Dept')[1] if safe_str(r.get('사용여부')).upper()!='N' and r['부서명']!='전부서'}),key=key('deps'),help='전부서 선택 시 모든 부서의 사용품목에 표시됩니다.')) if '부서명' in headers else ''
    fields={'관리품명':name.strip(),'관리규격':spec.strip(),'관리단위':unit.strip().upper(),'관리단위당수량':str(factor),'재고기준단위':base.strip(),'대분류':major.strip(),'중분류':middle.strip(),'사용여부':enabled,'OCS_수가코드':ocs.strip(),'OCS_표준코드':standard.strip(),'업체_제품명':vendor.strip(),'비고':note.strip(),'부서명':deps.strip()}
    st.markdown('#### ③ Hospital_Master 기존품목 비교')
    candidates=registration_candidates(rows,selected,fields)
    signature=comparison_signature(candidates)
    if candidates:
        st.warning(f'동일·유사 후보 {len(candidates):,}건 · 사용중지 품목 포함 · 자동 판정이 아닌 검토 후보입니다.')
        st.dataframe(pd.DataFrame([{'품목ID':r.get('병원품목ID',''),'관리품명':r.get('관리품명',''),'규격':r.get('관리규격',''),'단위':r.get('관리단위',''),'포장':r.get('관리단위당수량',''),'수가코드':r.get('OCS_수가코드',''),'표준코드':r.get('OCS_표준코드',''),'HIRA코드':r.get('Hira_코드',''),'상한가':money(r.get('Hira_상한금액','')),'사용':r.get('사용여부',''),'비교 사유':' · '.join(why)} for _,r,why,_,_ in candidates]),hide_index=True,use_container_width=True,height=min(350,40+35*len(candidates)))
    else: st.success('현재 비교 기준에 해당하는 기존 품목이 없습니다.')
    duplicate_code=any(x[3] for x in candidates)
    exact=any(x[4] for x in candidates)
    if duplicate_code: st.error('동일 OCS 수가코드가 있습니다. 신규 수가코드를 입력하세요.')
    elif exact: st.warning('동일 관리품명·규격도 사유를 남겨 강제등록할 수 있습니다.')
    # Changing inputs/candidates invalidates previous confirmation and PIN widgets.
    import hashlib,json
    form_token=hashlib.sha256(json.dumps([fields,signature],ensure_ascii=False,sort_keys=True).encode()).hexdigest()[:16]
    with st.form(f'reg_save_{rev}_{form_token}'):
        a,b=st.columns(2)
        force=a.checkbox('강제등록 (유사 또는 동일 품명·규격이어도 신규 품목으로 등록)')
        agree=b.checkbox('기존품목 비교 및 실제 OCS 등록정보를 확인했습니다.')
        reason=st.text_input('강제등록 사유 (강제등록 시 필수)',placeholder='예: 포장단위 상이, 별도 OCS 수가코드')
        st.caption('저장할 때만 MASTER 사번·PIN을 확인합니다.')
        a,b=st.columns(2);eid=a.text_input('MASTER 사번',max_chars=6);pin=b.text_input('PIN',type='password',max_chars=12)
        save=st.form_submit_button('신규 품목 저장',type='primary',use_container_width=True,disabled=duplicate_code)
    if save:
        try:
            if not agree: raise ValueError('중복 및 등록정보 확인에 체크하세요.')
            fields['재고기준단위']=infer_inventory_unit(fields['관리단위'],base,int(factor)) if fields['관리단위'] else base.strip()
            iid=save_registration(fields,selected,eid.strip(),pin,force=force,reason=reason,reviewed_signature=signature)
        except (ValueError,PermissionError) as exc: st.error(str(exc))
        except Exception: st.error('저장 또는 공식정보 조회 실패. 재시도 전에 등록 여부를 확인하세요.')
        else:
            st.session_state['reg_notice']=f'{iid} 신규 품목 등록 완료'
            for k in ('reg_selected','reg_hits','reg_total'):st.session_state.pop(k,None)
            st.rerun()


st.set_page_config(page_title='HISMEDI 치료재료대 조회', layout='wide')
try:
    st.set_option('client.disableDataExport', True)
except Exception:
    pass
# Keep the heading below Streamlit's fixed toolbar, with no extra header row on PC.
previous_choice = st.session_state.get('view_mode', '자동')
initial_mode = auto_view() if previous_choice == '자동' else previous_choice
max_width = '1900px' if initial_mode == '표형' else '780px'
st.markdown("""<style>
[data-testid="stMainBlockContainer"], .block-container {max-width: """ + max_width + """ !important;}
[data-testid="stMainBlockContainer"], .block-container {
    padding-top: 4rem !important;
    padding-bottom: 1.5rem !important;
    padding-left: 1.25rem !important; padding-right: 1.25rem !important;
}
[data-testid="stMainBlockContainer"] h2 {padding: 0; margin: 0; line-height: 1.25;}
[data-testid="stVerticalBlockBorderWrapper"] {overflow-wrap:anywhere;}
 .hira-review-stats {display:grid;grid-template-columns:minmax(280px,2.5fr) repeat(4,minmax(85px,1fr));gap:18px;align-items:center;border-top:1px solid rgba(128,128,128,.35);border-bottom:1px solid rgba(128,128,128,.35);padding:17px 0;margin:5px 0 9px;}
.hira-review-time {display:flex;flex-direction:column;gap:7px;font-size:.82rem;line-height:1.45;}
.hira-review-time strong {color:#c62828;font-size:.9rem;}
.hira-review-metric {text-align:center;display:flex;flex-direction:column;gap:9px;padding:5px 0;}
.hira-review-metric span {font-size:.85rem;}
.hira-review-metric b {font-size:1.35rem;font-variant-numeric:tabular-nums;}
@media(max-width:900px) {.hira-review-stats {grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;} .hira-review-time {grid-column:1/-1;} .hira-review-metric b {font-size:1.1rem;}}
@media(max-width:600px) {
    [data-testid="stMainBlockContainer"], .block-container {
        padding-top: 3.9rem !important;
        padding-left: 1rem !important;
        padding-right: 1rem !important;
    }
}
</style>""", unsafe_allow_html=True)
heading, controls = st.columns([3, 2], vertical_alignment='center')
with heading:
    st.markdown('## 치료재료대 조회')
with controls:
    choice = st.radio('보기 방식', ['자동', '표형', '카드형'], horizontal=True,
                      key='view_mode', on_change=reset_page, label_visibility='collapsed')
mode = auto_view() if choice == '자동' else choice
try:
    df, text = load_catalog(str(CSV), CSV.stat().st_mtime_ns)
except Exception:
    st.error('검색 인덱스를 읽을 수 없습니다. material/hira_catalog_index.csv를 확인하세요.')
    st.stop()
source_dates = sorted({m.group(0) for s in df.source.unique() for m in re.finditer(r'20\d{2}\.\d{1,2}\.\d{1,2}\.',s)},key=lambda s:tuple(map(int,s.strip('.').split('.'))))
st.caption(f'HISMEDI · {len(df):,}건 · 원본 적용일: '+(' / '.join(source_dates) if source_dates else '원본 파일 확인')+'　|　청구 전 해당 고시 및 공식 적용정보를 확인하세요.')
with st.form('search_form'):
    if mode == '표형':
        field,a,b,c = st.columns([6, 1, 1, 1.65], vertical_alignment='bottom')
        field.text_input('통합검색',key='query_input',placeholder='품명, 코드, 규격, 업체명',max_chars=120,label_visibility='collapsed')
    else:
        st.text_input('통합검색',key='query_input',placeholder='품명, 코드, 규격, 업체명',max_chars=120,label_visibility='collapsed')
        a,b,c = st.columns([1,1,1.7])
    go = a.form_submit_button('검색',type='primary',use_container_width=True)
    clear = b.form_submit_button('초기화',on_click=reset,use_container_width=True)
    new = c.form_submit_button('＋ OCS 신규등록',type='primary',use_container_width=True)
if go and not clear and not new:
    st.session_state['query']=st.session_state.query_input.strip()
    st.session_state['page']=0
    st.session_state.pop('official',None)
    st.session_state['selection_epoch']=st.session_state.get('selection_epoch',0)+1
q=st.session_state.get('query','')
if not q:
    st.info('검색어를 입력하세요. 예: 카테터 5FR')
elif len(q)<2:
    st.warning('검색어는 2글자 이상 입력하세요.')
notice=st.session_state.pop('reg_notice',None)
if notice: st.success(notice)
render_review()
prefill=st.session_state.pop('reg_prefill',None)
if new or prefill is not None:
    for k in ('reg_selected','reg_hits','reg_total','reg_query','reg_pick','reg_manual','reg_direct','reg_mode'):st.session_state.pop(k,None)
    st.session_state['reg_revision']=st.session_state.get('reg_revision',0)+1
    if prefill is not None:
        st.session_state['reg_hits']=[prefill]
        st.session_state['reg_total']=1
        st.session_state['reg_query']=prefill.get('mcatCd','')
    registration_dialog()
new = new or prefill is not None
if len(q)<2:
    st.stop()
hits=search(df,text,q)
st.write(f'검색결과 **{len(hits):,}건**')
if hits.empty:
    st.info('일치하는 품목이 없습니다. 검색어를 줄여 보세요.')
    st.stop()
def show_detail(i, r):
    st.write(f"**{r.itmNm} · {r.mcatCd}**")
    with st.spinner('심평원 전체 상세정보 조회 중...'):
        records=[]; complete=False; errors=[]; source='심평원 업무포털'
        try:
            records,complete=portal_records(r.mcatCd)
        except Exception as exc:
            errors.append('업무포털: '+type(exc).__name__)
        if not records:
            source='공식 OpenAPI'
            try:
                records=official(r.mcatCd)
            except Exception as exc:
                errors.append('공식 API: '+type(exc).__name__)
        if not records:
            source='마스터파일 (실시간 조회 실패)'
            records=[r.to_dict()]
    for error in errors: st.warning(error)
    st.caption(source)
    if source=='심평원 업무포털' and not complete:
        st.warning('일부 이력만 반환되었습니다.')
    if source!='심평원 업무포털':
        st.caption('업무포털 전체 항목 및 이력을 제공하지 않을 수 있습니다.')
    today=datetime.now(KST).date().isoformat()
    def day(x):
        x=str(x or '')
        return f'{x[:4]}-{x[4:6]}-{x[6:]}' if re.fullmatch(r'\d{8}',x) else x
    def rank(x):
        a,b=day(x.get('adtStaDd')),day(x.get('adtEndDd'))
        current=(not a or a<=today) and (not b or today<=b)
        return (current,norm(x.get('nomNm',''))==norm(r.nomNm),norm(x.get('itmNm',''))==norm(r.itmNm),a)
    records=sorted(records,key=rank,reverse=True)
    n=0
    if len(records)>1:
        n=st.selectbox('적용기록 / 변경이력',range(len(records)),format_func=lambda j: f"{j+1}. {day(records[j].get('adtStaDd'))} ~ {day(records[j].get('adtEndDd'))} | {records[j].get('nomNm','')}",key=f'record_{i}_{source}')
    full=detail_table(records, FIELD_ORDER if source=='심평원 업무포털' else tuple(EXTRA))
    # Retain every returned header and distinguish missing from a negative value.
    st.info(GUIDE)
    if st.secrets.get('review',{}).get('enabled',False) is True and st.button('＋ 이 품목 OCS 신규등록',type='primary',key=f'reg_from_detail_{i}'):
        st.session_state['reg_prefill']=r.to_dict()
        st.rerun()
    st.dataframe(pd.DataFrame({'항목':full.columns,'조회값':full.iloc[n].values}),hide_index=True,use_container_width=True,height=min(850,38+35*len(full.columns)))

# A dialog avoids adding a second permanent result panel below the table.
if hasattr(st,'dialog'):
    @st.dialog('치료재료 전체 상세정보',width='large')
    def detail_dialog(i):
        show_detail(i,df.loc[i])
else:
    def detail_dialog(i):
        show_detail(i,df.loc[i])

size=50 if mode=='표형' else 20
last=(len(hits)-1)//size
page=min(st.session_state.get('page',0),last)
st.session_state['page']=page
visible=hits.iloc[page*size:(page+1)*size]
labels={'mcatCd':'코드','itmNm':'품목명','nomNm':'규격','unit':'단위','kind':'급여구분','mxUnprc':'상한가','adtStaDd':'적용시작일','mnfEntpNm':'제조회사','impEntpNm':'수입(판매)업소'}
if mode=='표형':
    table=visible[list(labels)].copy()
    table['mxUnprc']=table['mxUnprc'].map(money)
    table=table.rename(columns=labels)
    widths=[90,340,90,55,165,100,110,190,180]
    hints={label:f'본인부담률 {label} ({rate}%) 인정여부' for label,rate in RATE_LABELS.items()}
    hints['중복인정']='급여와 선별급여(50%, 80%, 90%) 중복인정 여부'
    config={name:st.column_config.TextColumn(name,width=w,help=hints.get(name,name)) for name,w in zip(table.columns,widths)}
    st.caption('행 왼쪽 선택란을 클릭하면 본인부담률 A/B/E/F, 중복인정여부 및 심평원 전체 상세정보가 열립니다.')
    epoch=st.session_state.get('selection_epoch',0)
    table_key=f'results_{epoch}_{page}_{q}_{CSV.stat().st_mtime_ns}'
    event=st.dataframe(table,hide_index=True,use_container_width=True,height=min(700,38+35*len(table)),column_config=config,key=table_key,on_select='rerun',selection_mode='single-row')
    rows=event.selection.rows
    signature=(table_key,tuple(rows))
    if signature!=st.session_state.get('last_selection'):
        st.session_state['last_selection']=signature
        if not new and rows and 0<=rows[0]<len(visible):
            detail_dialog(visible.index[rows[0]])
else:
    for i,r in visible.iterrows():
        with st.container(border=True):
            st.write(r.itmNm)
            st.caption(f'{r.mcatCd} · {r.kind}')
            st.write(f'상한가: **{money(r.mxUnprc)}** · 적용: {r.adtStaDd}')
            st.write(f'규격: {r.nomNm} / 단위: {r.unit}')
            st.caption(f'{r.mnfEntpNm} / {r.impEntpNm}')
            if st.button('전체 상세정보',key=f'open_{i}',use_container_width=True) and not new:
                detail_dialog(i)
if last:
    a,b,c=st.columns(3)
    def move(delta):
        st.session_state['page']=max(0,min(last,page+delta))
        st.session_state['last_selection']=None
    a.button('이전',disabled=page==0,on_click=move,args=(-1,),use_container_width=True)
    b.caption(f'{page+1} / {last+1} 페이지')
    c.button('다음',disabled=page==last,on_click=move,args=(1,),use_container_width=True)
