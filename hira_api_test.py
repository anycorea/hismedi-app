# -*- coding: utf-8 -*-
"""HISMEDI 심평원 치료재료대정보 PC용 직접조회 테스트.

실행: streamlit run hira_api_test.py
구글시트 / 기존 HISMEDI 운영 DB에 기록하지 않습니다.
업무포털 내부 인터페이스는 공식 외부 API가 아니므로 변경될 수 있습니다.
"""
from __future__ import annotations

import re
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from urllib.parse import unquote

import pandas as pd
import streamlit as st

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


def _classify_keyword(keyword: str) -> dict[str, str]:
    """단일 통합 검색어를 입력했을 때 서버 파라미터 힌트를 추론."""
    q = keyword.strip()
    upper_q = q.upper()
    if re.fullmatch(r'[A-Z][0-9A-Z-]{3,19}', upper_q) and any(ch.isdigit() for ch in upper_q):
        return {'mcatCd': upper_q}
    return {}


def make_request(
    keyword: str = '',
    code: str = '',
    item_name: str = '',
    spec_name: str = '',
    maker_name: str = '',
    importer_name: str = '',
    page: int = 1,
    per_page: int = 20,
) -> bytes:
    """통합 검색어 및 세부 필드 조건을 포함한 SSV 요청 생성."""
    kw = keyword.strip()
    hint = _classify_keyword(kw) if kw else {}
    req_code = (code.strip().upper() or hint.get('mcatCd', ''))

    # 세부 항목을 직접 입력하지 않고 통합 검색어만 넣은 경우 첫 단어를 품목명 힌트로 전달
    first_tok = kw.split()[0] if (kw and not hint and not any([code, item_name, spec_name, maker_name, importer_name])) else ''
    req_item = item_name.strip() or first_tok
    req_spec = spec_name.strip()
    req_maker = maker_name.strip()
    req_importer = importer_name.strip()

    names = [
        'mcatCd', 'itmNm', 'nomNm', 'engNm', 'mnfEntpNm', 'impEntpNm',
        'tmcatPayTpCd', 'currentPage', 'recordCountPerPage', 'firstIndex',
        'totCnt', 'rvcCnt', 'addLastIndex',
    ]
    values = [
        req_code,
        req_item,
        req_spec,
        '',
        req_maker,
        req_importer,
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


def format_date(s: str) -> str:
    if re.fullmatch(r'\d{8}', s):
        return f'{s[:4]}-{s[4:6]}-{s[6:]}'
    return s


def normalize_unit(s: str) -> str:
    return re.sub(r'^1\s*(EA|SET|KIT|UNIT|BOX|PACK|ROLL)$', r'\1', str(s).strip().upper())


def _norm_text(val: object) -> str:
    return re.sub(r'\s+', ' ', str(val or '').strip().lower())


def filter_rows(
    rows: list[dict[str, str]],
    keyword: str = '',
    code: str = '',
    item_name: str = '',
    spec_name: str = '',
    maker_name: str = '',
    importer_name: str = '',
) -> list[dict[str, str]]:
    """통합 검색어(전체 항목 대상, 공백 구분 AND 검색) 및 상세 필드 조건 필터링."""
    tokens = [_norm_text(t) for t in keyword.strip().split() if t.strip()]
    c_q = _norm_text(code)
    i_q = _norm_text(item_name)
    s_q = _norm_text(spec_name)
    m_q = _norm_text(maker_name)
    imp_q = _norm_text(importer_name)

    matched: list[dict[str, str]] = []
    for row in rows:
        row_code = _norm_text(row.get('mcatCd'))
        row_item = _norm_text(row.get('itmNm'))
        row_spec = _norm_text(row.get('nomNm'))
        row_maker = _norm_text(row.get('mnfEntpNm'))
        row_importer = _norm_text(row.get('impEntpNm'))

        if tokens:
            haystack = ' | '.join(_norm_text(v) for v in row.values() if v)
            if not all(tok in haystack for tok in tokens):
                continue

        if c_q and c_q not in row_code:
            continue
        if i_q and i_q not in row_item:
            continue
        if s_q and s_q not in row_spec:
            continue
        if m_q and m_q not in row_maker:
            continue
        if imp_q and imp_q not in row_importer:
            continue
        matched.append(row)
    return matched


def view_table(items: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(items)
    if df.empty:
        return df
    df = df.rename(columns=FIELD_NAMES)
    df['단위'] = df.get('단위(원본)', pd.Series([''] * len(df))).map(normalize_unit)
    for col in ('적용시작일', '적용종료일'):
        if col in df.columns:
            df[col] = df[col].map(format_date)
    for col in ('상한금액', '업체판매단가'):
        if col in df.columns:
            df[col] = df[col].map(lambda x: f'{int(x):,}' if str(x).isdigit() else str(x))
    ordered = [FIELD_NAMES[k] for k in FIELD_ORDER if FIELD_NAMES[k] in df.columns]
    if '단위(원본)' in ordered:
        ordered.insert(ordered.index('단위(원본)') + 1, '단위')
    return df[[*dict.fromkeys(ordered), *[c for c in df.columns if c not in ordered]]]


@st.cache_data(ttl=180, show_spinner=False)
def direct_lookup(
    keyword: str = '',
    code: str = '',
    item_name: str = '',
    spec_name: str = '',
    maker_name: str = '',
    importer_name: str = '',
    page: int = 1,
) -> tuple[list[dict], dict]:
    payload = make_request(
        keyword=keyword,
        code=code,
        item_name=item_name,
        spec_name=spec_name,
        maker_name=maker_name,
        importer_name=importer_name,
        page=page,
    )
    req = urllib.request.Request(
        PORTAL_URL,
        data=payload,
        method='POST',
        headers={
            'Content-Type': 'text/plain; charset=UTF-8',
            'Accept': '*/*',
            'User-Agent': 'HISMEDI-SSV-Connection-Test/1.0',
        },
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        body = resp.read(2_000_000)
    rows, meta = parse_ssv(body)
    if meta.get('error_code') not in (None, '', '0'):
        raise ValueError('업무포털 응답에서 오류코드를 반환했습니다.')
    return rows, meta


def official_lookup(
    keyword: str = '',
    code: str = '',
    item_name: str = '',
    spec_name: str = '',
    maker_name: str = '',
    importer_name: str = '',
) -> tuple[list[dict], int | None]:
    try:
        key = str(st.secrets['hira_api']['service_key']).strip()
    except (KeyError, TypeError) as exc:
        raise ValueError('공식 OpenAPI 인증키가 설정되지 않았습니다.') from exc
    if not key:
        raise ValueError('공식 OpenAPI 인증키가 비어 있습니다.')
    import requests

    hint = _classify_keyword(keyword) if keyword.strip() else {}
    req_code = code.strip().upper() or hint.get('mcatCd', '')

    params: dict[str, str | int] = {
        'ServiceKey': unquote(key),
        'pageNo': 1,
        'numOfRows': 100,
    }
    if req_code:
        params['mcatCd'] = req_code
    if item_name.strip():
        params['itmNm'] = item_name.strip()
    if spec_name.strip():
        params['nomNm'] = spec_name.strip()
    if maker_name.strip():
        params['mnfEntpNm'] = maker_name.strip()
    if importer_name.strip():
        params['impEntpNm'] = importer_name.strip()

    response = requests.get(API_URL, params=params, timeout=(8, 25))
    response.raise_for_status()
    root = ET.fromstring(response.content)
    status = root.findtext('.//resultCode')
    if status and status not in ('00', '0', 'NORMAL_SERVICE', 'INFO-000'):
        raise ValueError(f'공식 OpenAPI 응답 코드: {status}')
    items = [{c.tag.split('}')[-1]: c.text or '' for c in item}
             for item in root.findall('.//item')]
    items = filter_rows(
        items,
        keyword=keyword,
        code=code,
        item_name=item_name,
        spec_name=spec_name,
        maker_name=maker_name,
        importer_name=importer_name,
    )
    count = _to_int(root.findtext('.//totalCount'))
    return items, count


st.set_page_config(page_title='HISMEDI 치료재료 이력 직접조회', layout='wide')
st.markdown("""<style>
[data-testid="stMainBlockContainer"], .block-container {
    max-width:1500px!important;
    padding-top:4.75rem!important;
    padding-bottom:2.5rem!important;
}
[data-testid="stMain"] .block-container > div:first-child {margin-top:0!important;}
[data-testid="stTabs"] button p {font-size:1.05rem!important;font-weight:700!important;}
[data-testid="stTabs"] [role="tablist"] {gap:1.25rem!important;flex-wrap:wrap;}
@media (max-height:760px) {
    [data-testid="stMainBlockContainer"], .block-container {padding-top:3.5rem!important;}
}
</style>""", unsafe_allow_html=True)
st.markdown('### 심평원 치료재료대정보 · 현재 정보 및 변경이력')
st.caption('코드 · 품목명 · 규격 · 제조회사 · 수입(판매)업소 · 재질 등 전체 항목 통합검색 지원')

with st.form('lookup_form'):
    c_main, c_pages, c_btn = st.columns([4.5, 1.5, 1.3], vertical_alignment='bottom')
    with c_main:
        keyword_in = st.text_input(
            '통합 검색어 (전체 항목 대상)',
            value='',
            max_chars=120,
            placeholder='코드, 품목명, 규격, 제조사, 수입업소, 재질 등 무엇이든 입력 (띄어쓰기로 다중 조건 검색 가능)',
        )
    with c_pages:
        max_pages_in = st.selectbox(
            '최대 조회 페이지 (20건/페이지)',
            options=[3, 5, 10, 20, 40],
            index=1,
            help='전체 건수가 많을 때 멈춤을 방지하기 위해 조회 페이지 수를 제한합니다.',
        )
    with c_btn:
        submit = st.form_submit_button('조회하기', type='primary', use_container_width=True)

    with st.expander('세부 항목별 조건 추가 (선택)'):
        f1, f2, f3, f4, f5 = st.columns(5)
        with f1:
            code_in = st.text_input('치료재료코드', value='', max_chars=32, placeholder='예: A1234567')
        with f2:
            item_in = st.text_input('품목명', value='', max_chars=100, placeholder='예: 카테터')
        with f3:
            spec_in = st.text_input('규격', value='', max_chars=100, placeholder='예: 5FR')
        with f4:
            maker_in = st.text_input('제조회사', value='', max_chars=100, placeholder='예: 메드트로닉')
        with f5:
            importer_in = st.text_input('수입(판매)업소', value='', max_chars=100, placeholder='예: 한국존슨앤드존슨')

if submit:
    q_data = {
        'keyword': keyword_in.strip(),
        'code': code_in.strip().upper(),
        'item_name': item_in.strip(),
        'spec_name': spec_in.strip(),
        'maker_name': maker_in.strip(),
        'importer_name': importer_in.strip(),
    }
    if not any(q_data.values()):
        st.error('통합 검색어 또는 세부 항목 조건을 하나 이상 입력하세요.')
    else:
        st.session_state['search_query'] = q_data
        st.session_state['max_pages'] = int(max_pages_in)

query = st.session_state.get('search_query')
page_limit = int(st.session_state.get('max_pages', 5))

if query:
    label_parts = [v for v in query.values() if v]
    query_label = '_'.join(label_parts) or 'result'
    safe_filename = re.sub(r'[^A-Za-z0-9가-힣_-]+', '_', query_label)[:60]

    try:
        with st.spinner('심평원 업무포털 1페이지 조회 중...'):
            rows, meta = direct_lookup(**query, page=1)
        if not rows:
            st.warning('통신은 성공했지만 조회된 이력이 없습니다.')
        else:
            total = meta.get('total') or len(rows)
            all_rows = list(rows)
            has_exact_code = bool(query['code'] or _classify_keyword(query['keyword']).get('mcatCd'))
            effective_cap = 26 if has_exact_code else page_limit
            target_last_page = min(effective_cap, (total + 19) // 20)

            if target_last_page >= 2:
                status_box = st.empty()
                prog_bar = st.progress(0.0)
                for idx, pg in enumerate(range(2, target_last_page + 1), start=1):
                    status_box.info(f'서버 보고 {total:,}건 중 추가 페이지 조회 중... ({pg}/{target_last_page} 페이지)')
                    try:
                        nxt, _ = direct_lookup(**query, page=pg)
                    except (TimeoutError, urllib.error.URLError):
                        st.warning(f'{pg}페이지 응답 지연으로 그 이전까지 수집된 {len(all_rows)}건으로 결과를 표시합니다.')
                        break
                    if not nxt:
                        break
                    all_rows.extend(nxt)
                    prog_bar.progress(idx / max(1, target_last_page - 1))
                status_box.empty()
                prog_bar.empty()

            all_rows = filter_rows(all_rows, **query)

            unique = {}
            for item in all_rows:
                key = (
                    item.get('mcatCd'), item.get('adtStaDd'), item.get('adtEndDd'),
                    item.get('tmcatPayTpCd'), item.get('mxUnprc'), item.get('itmNm'), item.get('nomNm'),
                )
                unique[key] = item
            all_rows = list(unique.values())
            all_rows.sort(key=lambda x: (x.get('adtStaDd', ''), x.get('mcatCd', '')), reverse=True)

            if not all_rows:
                st.warning(
                    f'조회한 {target_last_page}개 페이지(총 {len(rows) if target_last_page == 1 else "수집"}건) 내에서 '
                    '입력한 검색어와 정확히 일치하는 항목이 없습니다. 최대 조회 페이지를 늘리거나 세부 항목을 지정해 보세요.'
                )
            else:
                df = view_table(all_rows)
                st.success(
                    f'조회 완료 · 일치 항목 {len(df)}건 '
                    f'(조회 페이지: {target_last_page}p / 서버 보고 전체: {total:,}건)'
                )

                refine = st.text_input('결과 내 재검색 (현재 조회된 표에서 즉시 필터링)', value='', placeholder='추가 키워드 입력...')
                if refine.strip():
                    ref_tokens = [_norm_text(t) for t in refine.strip().split() if t.strip()]
                    mask = df.apply(
                        lambda r: all(tok in ' | '.join(_norm_text(v) for v in r.values) for tok in ref_tokens),
                        axis=1,
                    )
                    df = df[mask].reset_index(drop=True)

                if df.empty:
                    st.warning('결과 내 재검색 조건에 해당하는 행이 없습니다.')
                else:
                    current = df.iloc[0]
                    c1, c2, c3 = st.columns(3)
                    c1.metric('최신 치료재료코드', current.get('치료재료코드', ''))
                    c2.metric('최신 급여상태', current.get('급여구분', ''))
                    c3.metric('최신 상한금액', current.get('상한금액', ''))

                    tab1, tab2, tab3 = st.tabs(['현재 적용정보 (첫 행 기준)', f'변경이력 ({len(df)}건)', '전체 응답항목'])
                    with tab1:
                        fields = [f for f in MAIN_FIELDS if f in df.columns]
                        st.dataframe(
                            pd.DataFrame({'항목': fields, '조회값': [current[f] for f in fields]}),
                            hide_index=True,
                            use_container_width=True,
                        )
                    with tab2:
                        st.dataframe(
                            df[[f for f in HISTORY_FIELDS if f in df.columns]],
                            hide_index=True,
                            use_container_width=True,
                            height=min(600, 80 + len(df) * 35),
                        )
                    with tab3:
                        st.dataframe(
                            df,
                            hide_index=True,
                            use_container_width=True,
                            height=min(700, 80 + len(df) * 35),
                        )
                    st.download_button(
                        '검색결과 CSV 다운로드',
                        df.to_csv(index=False).encode('utf-8-sig'),
                        file_name=f'HIRA_history_{safe_filename}.csv',
                        mime='text/csv',
                    )
    except Exception as exc:
        if isinstance(exc, urllib.error.HTTPError):
            st.warning(f'업무포털 응답 오류 HTTP {exc.code}')
        elif isinstance(exc, (TimeoutError, urllib.error.URLError)):
            st.warning('직접조회 응답시간 초과 또는 네트워크 접근 실패입니다. PC 로컬 실행에서 확인해 주세요.')
        else:
            st.warning(f'업무포털 직접조회 실패: {type(exc).__name__} (요청 형식 또는 응답을 확인하세요).')
        st.info('Streamlit Cloud에서는 앞서 시간 초과가 발생했습니다. PC에서 이 파일을 로컬로 실행하면 PC 네트워크로 직접 조회합니다.')
        with st.expander('공식 OpenAPI로 현재정보만 조회 (선택)'):
            if st.button('공식 OpenAPI 조회'):
                try:
                    items, _ = official_lookup(**query)
                    if items:
                        api_names = {
                            'mcatCd': '치료재료코드', 'itmNm': '품목명', 'nomNm': '규격',
                            'unit': '단위(원본)', 'payTpNm': '급여구분', 'mxUnprc': '상한금액',
                            'mnfEntpNm': '제조회사', 'impEntpNm': '수입(판매)업소',
                            'mdivCd': '중분류코드', 'mdivCdNm': '중분류명',
                            'ldivCd': '대분류코드', 'ldivCdNm': '대분류명',
                            'ldgrpCd': '대분류군코드', 'ldgrpCdNm': '대분류군명',
                        }
                        api_df = pd.DataFrame(items).rename(columns=api_names)
                        st.dataframe(api_df, hide_index=True, use_container_width=True)
                    else:
                        st.info('공식 OpenAPI에서도 결과가 없습니다.')
                except Exception as api_exc:
                    st.error(f'OpenAPI 조회 실패: {type(api_exc).__name__}. 인증키 및 이용상태를 확인하세요.')
