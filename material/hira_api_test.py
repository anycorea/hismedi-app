# -*- coding: utf-8 -*-
"""Read-only HISMEDI catalog search. Run from repository root or material folder."""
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
SEARCH = ['mcatCd','itmNm','nomNm','mnfEntpNm','impEntpNm','kind']
KST = timezone(timedelta(hours=9))

def norm(value):
    return unicodedata.normalize('NFKC', str(value)).casefold()

@st.cache_resource(show_spinner=False)
def load_catalog(path, version):
    df = pd.read_csv(path, dtype=str, keep_default_na=False, encoding='utf-8-sig')
    if not set(COLUMNS).issubset(df.columns) or df.empty:
        raise ValueError('검색 인덱스 구조 오류')
    df = df[COLUMNS].drop_duplicates().reset_index(drop=True)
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
DETAIL_ORDER=['mcatCd','itmNm','nomNm','unit','matNm','mnfEntpNm','impEntpNm','adtStaDd','adtEndDd','tmcatPayTpCd','payTpNm','sellEptUnprc','mxUnprc','crspMcatCd','slfBrdnRtCzaApvYn','slfBrdnRtCzbApvYn','slfBrdnRtCzeApvYn','essSelPayDpApvYn','kind','source']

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

st.set_page_config(page_title='HISMEDI 치료재료대 조회', layout='wide')
# Keep the heading below Streamlit's fixed toolbar, with no extra header row on PC.
previous_choice = st.session_state.get('view_mode', '자동')
initial_mode = auto_view() if previous_choice == '자동' else previous_choice
max_width = '1450px' if initial_mode == '표형' else '780px'
st.markdown("""<style>
[data-testid="stMainBlockContainer"], .block-container {max-width: """ + max_width + """ !important;}
[data-testid="stMainBlockContainer"], .block-container {
    padding-top: 4rem !important;
    padding-bottom: 1.5rem !important;
}
[data-testid="stMainBlockContainer"] h2 {padding: 0; margin: 0; line-height: 1.25;}
[data-testid="stVerticalBlockBorderWrapper"] {overflow-wrap:anywhere;}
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
        field,a,b = st.columns([6, 1, 1], vertical_alignment='bottom')
        field.text_input('통합검색',key='query_input',placeholder='품명, 코드, 규격, 업체명',max_chars=120,label_visibility='collapsed')
    else:
        st.text_input('통합검색',key='query_input',placeholder='품명, 코드, 규격, 업체명',max_chars=120,label_visibility='collapsed')
        a,b = st.columns(2)
    go = a.form_submit_button('검색',type='primary',use_container_width=True)
    clear = b.form_submit_button('초기화',on_click=reset,use_container_width=True)
if go and not clear:
    st.session_state['query']=st.session_state.query_input.strip()
    st.session_state['page']=0
    st.session_state.pop('official',None)
q=st.session_state.get('query','')
if not q:
    st.info('검색어를 입력하세요. 예: 카테터 5FR')
    st.stop()
if len(q)<2:
    st.warning('검색어는 2글자 이상 입력하세요.')
    st.stop()
hits=search(df,text,q)
st.write(f'검색결과 **{len(hits):,}건**')
if hits.empty:
    st.info('일치하는 품목이 없습니다. 검색어를 줄여 보세요.')
    st.stop()
def show_detail(i, r):
    st.caption('마스터파일 원본 항목 전체 (실시간 정보 아님)')
    local=detail_table([r.to_dict()], COLUMNS)
    st.dataframe(pd.DataFrame({'항목':local.columns,'조회값':local.iloc[0].values}),hide_index=True,use_container_width=True,height=425)
    if st.button('심평원 전체 상세 및 변경이력 조회',key=f'official_{i}'):
        result={'index':i,'portal':[],'api':[],'errors':[],'complete':False}
        with st.spinner('선택 품목의 심평원 전체 정보 조회 중...'):
            try:
                result['portal'],result['complete']=portal_records(r.mcatCd)
            except Exception as exc:
                result['errors'].append('업무포털: '+type(exc).__name__)
            if not result['portal'] or not result['complete']:
                try: result['api']=official(r.mcatCd)
                except Exception as exc: result['errors'].append('공식 API: '+type(exc).__name__)
        st.session_state['official']=result
    result=st.session_state.get('official')
    if not isinstance(result,dict) or result.get('index')!=i: return
    for error in result['errors']: st.warning(error+' · 연결 또는 인증 설정 확인')
    for name,records in [('심평원 업무포털 전체 응답',result['portal']),('공식 OpenAPI 전체 응답',result['api'])]:
        if not records: continue
        st.markdown('**'+name+'**')
        if name.startswith('심평원') and not result['complete']: st.warning('조회 범위 제한: 전체 이력이 아닐 수 있습니다.')
        if name.startswith('공식'): st.caption('업무포털과 제공 항목 및 이력 범위가 다를 수 있습니다.')
        records=sorted(records,key=lambda x:(x.get('adtStaDd',''),x.get('adtEndDd','')),reverse=True)
        full=detail_table(records, FIELD_ORDER if name.startswith('심평원') else ())
        record=st.selectbox('상세 적용기록 선택',range(len(records)),format_func=lambda n: f"{n+1}. {records[n].get('adtStaDd','')} ~ {records[n].get('adtEndDd','')} | {records[n].get('nomNm','')}",key=f'record_{i}_{name}')
        st.dataframe(pd.DataFrame({'항목':full.columns,'조회값':full.iloc[record].values}),hide_index=True,use_container_width=True,height=min(850,38+35*len(full.columns)))
        st.caption(f'전체 반환 기록 {len(full):,}건 · 모든 응답 열 유지')
        st.dataframe(full,hide_index=True,use_container_width=True,height=min(480,38+35*len(full)))
        st.download_button('전체 상세 CSV 다운로드',full.to_csv(index=False).encode('utf-8-sig'),file_name=f'HIRA_{r.mcatCd}_detail.csv',mime='text/csv',key=f'download_{i}_{name}')
    if not result['portal'] and not result['api']: st.info('실시간 상세정보를 받지 못했습니다. 위 마스터파일 정보만 확인 가능합니다.')

size=50 if mode == '표형' else 20
last=(len(hits)-1)//size
page=min(st.session_state.get('page',0),last)
st.session_state['page']=page
visible=hits.iloc[page*size:(page+1)*size]
if mode == '표형':
    labels={'mcatCd':'코드','itmNm':'품목명','nomNm':'규격','unit':'단위','kind':'급여구분','mxUnprc':'상한금액','mnfEntpNm':'제조회사','impEntpNm':'수입(판매)업소','adtStaDd':'적용시작일'}
    table=visible[list(labels)].copy()
    table['mxUnprc']=table['mxUnprc'].map(money)
    st.dataframe(table.rename(columns=labels),hide_index=True,use_container_width=True,height=min(650, 38+35*len(table)))
    options=list(visible.index)
    def item_label(i):
        r=visible.loc[i]
        return f'{r.mcatCd} | {r.itmNm} | {r.nomNm}'
    selected=st.selectbox('상세정보 및 공식 API 확인할 품목', [None]+options, format_func=lambda i: '품목 선택' if i is None else item_label(i), key=f'detail_{page}_{q}')
    if selected is not None:
        with st.container(border=True):
            r=visible.loc[selected]
            st.write(r.itmNm, r.mcatCd, money(r.mxUnprc))
            show_detail(selected,r)
else:
    for i,r in visible.iterrows():
        with st.container(border=True):
            st.write(r.itmNm)
            st.caption(f'{r.mcatCd} · {r.kind}')
            st.write(f'상한금액: **{money(r.mxUnprc)}**')
            st.write(f'규격: {r.nomNm}  /  단위: {r.unit}')
            with st.expander('상세정보'):
                show_detail(i,r)
a,b,c=st.columns([1,1,1]);
def move(delta):
    st.session_state['page']=max(0,min(last,page+delta))
a.button('이전',disabled=page==0,on_click=move,args=(-1,),use_container_width=True)
b.caption(f'{page+1} / {last+1} 페이지')
c.button('다음',disabled=page==last,on_click=move,args=(1,),use_container_width=True)
st.download_button('검색결과 CSV',hits.to_csv(index=False).encode('utf-8-sig'),file_name='HIRA_search.csv',mime='text/csv')
