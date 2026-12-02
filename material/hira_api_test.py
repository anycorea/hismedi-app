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
    st.session_state['selection_epoch']=st.session_state.get('selection_epoch',0)+1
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
labels={'mcatCd':'코드','itmNm':'품목명','nomNm':'규격','unit':'단위','kind':'급여구분','mxUnprc':'상한가','adtStaDd':'적용시작일',**EXTRA,'mnfEntpNm':'제조회사','impEntpNm':'수입(판매)업소'}
if mode=='표형':
    table=visible[list(labels)].copy()
    table['mxUnprc']=table['mxUnprc'].map(money)
    for col in EXTRA:
        table[col]=table[col].replace('', '—')
    table=table.rename(columns=labels)
    widths=[82,250,65,45,90,85,94,38,38,38,38,76,130,115]
    hints={label:f'본인부담률 {label} ({rate}%) 인정여부' for label,rate in RATE_LABELS.items()}
    hints['중복인정']='급여와 선별급여(50%, 80%, 90%) 중복인정 여부'
    config={name:st.column_config.TextColumn(name,width=w,help=hints.get(name,name)) for name,w in zip(table.columns,widths)}
    st.caption('행 왼쪽 선택란을 클릭하면 심평원 전체 상세정보가 열립니다. A=50% · B=80% · E=90% · F=95% · —=미제공')
    epoch=st.session_state.get('selection_epoch',0)
    table_key=f'results_{epoch}_{page}_{q}_{CSV.stat().st_mtime_ns}'
    event=st.dataframe(table,hide_index=True,use_container_width=True,height=min(700,38+35*len(table)),column_config=config,key=table_key,on_select='rerun',selection_mode='single-row')
    rows=event.selection.rows
    signature=(table_key,tuple(rows))
    if signature!=st.session_state.get('last_selection'):
        st.session_state['last_selection']=signature
        if rows and 0<=rows[0]<len(visible):
            detail_dialog(visible.index[rows[0]])
else:
    for i,r in visible.iterrows():
        with st.container(border=True):
            st.write(r.itmNm)
            st.caption(f'{r.mcatCd} · {r.kind}')
            st.write(f'상한가: **{money(r.mxUnprc)}** · 적용: {r.adtStaDd}')
            st.write(f'규격: {r.nomNm} / 단위: {r.unit}')
            st.caption(' · '.join(f'{label}: {r[k] or "—"}' for k,label in EXTRA.items()))
            st.caption(f'{r.mnfEntpNm} / {r.impEntpNm}')
            if st.button('전체 상세정보',key=f'open_{i}',use_container_width=True):
                detail_dialog(i)
if last:
    a,b,c=st.columns(3)
    def move(delta):
        st.session_state['page']=max(0,min(last,page+delta))
        st.session_state['last_selection']=None
    a.button('이전',disabled=page==0,on_click=move,args=(-1,),use_container_width=True)
    b.caption(f'{page+1} / {last+1} 페이지')
    c.button('다음',disabled=page==last,on_click=move,args=(1,),use_container_width=True)
