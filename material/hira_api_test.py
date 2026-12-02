# -*- coding: utf-8 -*-
"""Read-only HISMEDI catalog search. Run from repository root or material folder."""
from pathlib import Path
import re
import sys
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
    st.write('제조회사:',r.mnfEntpNm)
    st.write('수입(판매)업소:',r.impEntpNm)
    st.write('적용기간:',r.adtStaDd,'~',r.adtEndDd)
    st.caption(r.source)
    if st.button('공식 API 정보 확인',key=f'official_{i}'):
        try:
            with st.spinner('공식 정보 조회 중'):
                records=official(r.mcatCd)
            st.session_state['official']=(i,records,None)
        except Exception as exc:
            st.session_state['official']=(i,[],type(exc).__name__)
    result=st.session_state.get('official')
    if result and result[0]==i:
        if result[2]: st.warning('공식 조회 실패: '+result[2]+' · 인증키 또는 연결 상태 확인')
        elif not result[1]: st.info('공식 API 응답에 해당 코드가 없습니다.')
        else:
            st.caption('공식 API 반환 기록 (전체 변경이력 제공 여부는 API 범위에 따름)')
            fields={'mcatCd':'코드','itmNm':'품명','nomNm':'규격','mxUnprc':'상한금액','payTpNm':'급여구분','adtStaDd':'시작일','adtEndDd':'종료일','mnfEntpNm':'제조회사'}
            data=pd.DataFrame(result[1]); st.dataframe(data[[c for c in fields if c in data]].rename(columns=fields),hide_index=True,use_container_width=True)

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
