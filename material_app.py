# HISMEDI 치료재료 관리 — Hospital_Master 통합 운영 버전
# 기존 material_app.py의 로그인 디자인/시작 화면을 이식했습니다.
from __future__ import annotations
import base64, hashlib, hmac, json, logging, re, secrets, uuid, time
from html import escape
import requests
import urllib.request
import unicodedata
import xml.etree.ElementTree as ET
from urllib.parse import unquote
from pathlib import Path
from io import BytesIO
from datetime import datetime, timedelta, timezone
from collections import defaultdict
from threading import RLock
import pandas as pd
import streamlit as st
import gspread
from gspread.exceptions import WorksheetNotFound
from google.oauth2.service_account import Credentials
from google.auth.transport.requests import AuthorizedSession
from PIL import Image
from hira_sync_core import resolve_record as hira_resolve_record, assess_price as hira_assess_price, iso_date as hira_iso_date, fetch_code as hira_fetch_code

BASE_DIR = Path(__file__).resolve().parent
LOGO_FILE = BASE_DIR / "Hismedi_logo.png"
BUILDING_FILE = BASE_DIR / "Hismedi_building.jpg"
try:
    page_icon = Image.open(LOGO_FILE).copy() if LOGO_FILE.is_file() else "🏥"
except Exception:
    page_icon = "🏥"
st.set_page_config(page_title="HISMEDI | 치료재료 관리", page_icon=page_icon, layout="wide")
KST = timezone(timedelta(hours=9))
LOGGER = logging.getLogger("hismedi.material")
HIRA_PRICE_FIELD = 'Hira_상한금액'

def normalize_hira_change_field(value):
    """HIRA_Change의 이전 상한가 항목명을 병원 DB 컬럼명으로 해석한다."""
    field = str(value or '').strip()
    return HIRA_PRICE_FIELD if field in ('상한금액', HIRA_PRICE_FIELD) else field

def now(): return datetime.now(KST).isoformat(timespec="seconds")

def spreadsheet_id(): return st.secrets["treatments"]["spreadsheet_id"]

@st.cache_resource(show_spinner=False)
def book():
    cred = Credentials.from_service_account_info(dict(st.secrets["gcp_service_account"]), scopes=["https://www.googleapis.com/auth/spreadsheets"])
    return gspread.authorize(cred).open_by_key(spreadsheet_id())

@st.cache_resource(show_spinner=False)
def ws(name):
    return book().worksheet(name)

def safe_str(v): return "" if v is None else str(v).strip()

def sheet_data(name, ttl_key=None):
    values=ws(name).get_all_values()
    if not values: raise ValueError(f"{name} 시트의 헤더가 없습니다.")
    headers=[safe_str(x) for x in values[0]]
    if len(set(x for x in headers if x)) != len([x for x in headers if x]):
        raise ValueError(f"{name}: 헤더가 중복되어 있습니다.")
    records=[]
    for n,row in enumerate(values[1:],2):
        if not any(safe_str(x) for x in row): continue
        rec={h:safe_str(row[i]) if i<len(row) else "" for i,h in enumerate(headers) if h}
        rec["_row"]=n
        records.append(rec)
    return headers,records

@st.cache_data(ttl=35, show_spinner=False)
def load(name): return sheet_data(name)

def refresh():
    load.clear()
    st.session_state['hm_grid_epoch']=st.session_state.get('hm_grid_epoch',0)+1

@st.cache_resource(show_spinner=False)
def request_write_lock():
    """Serialize request state changes across sessions in this app process."""
    return RLock()

@st.cache_resource(show_spinner=False)
def catalog_write_lock():
    """Share new-item ID allocation and catalog writes in this app process."""
    return RLock()

def colref(index):
    result=""
    while index:
        index,remain=divmod(index-1,26)
        result=chr(65+remain)+result
    return result

def set_fields(sheet, record, changes, headers):
    require_real_session_write()
    """Update only named cells; never overwrite unrelated columns."""
    for key in changes:
        if key not in headers: raise ValueError(f"{sheet}에 '{key}' 열이 없습니다.")
    ops=[{'range':f'{colref(headers.index(key)+1)}{record["_row"]}', 'values':[[safe_str(value)]]}
         for key,value in changes.items()]
    if ops: ws(sheet).batch_update(ops,value_input_option='RAW')
    refresh()

def append_fields(sheet, values, headers):
    require_real_session_write()
    row=[safe_str(values.get(h,'')) for h in headers]
    ws(sheet).append_row(row, value_input_option='RAW')
    refresh()

def require_columns(headers, required, name):
    missing=[c for c in required if c not in headers]
    if missing: raise ValueError(f"{name} 누락 컬럼: {', '.join(missing)}")

def active(v): return str(v).strip().upper() != 'N'

def master_authorized():
    eid=st.session_state.get('employee_id','')
    _,rows=sheet_data('Emp')
    return any(r.get('사번')==eid and r.get('권한','').upper()=='MASTER' and active(r.get('사용여부')) for r in rows)

def require_real_session_write():
    if st.session_state.get('preview_user'):
        raise PermissionError('USER 화면 미리보기에서는 실제 저장이 차단됩니다. 본인 계정으로 로그인하여 테스트해 주세요.')

def must_master():
    if not master_authorized() or st.session_state.get('preview_user') or st.session_state.get('hm_user_mode'):
        raise PermissionError('MASTER 권한이 필요합니다.')

EMP_REQUIRED=['사번','소속부서','이름','관리부서','권한','사용여부','PIN해시','PIN솔트','변경필요','최종수정일']
DEPT_REQUIRED=['부서코드','그룹명','부서명','사용여부']
MASTER_REQUIRED=['병원품목ID','관리품명','관리규격','관리단위','사용여부']
PACK_HEADERS=['관리단위당수량']  # 재고기준단위는 선택 컬럼 (BOX/PACK은 EA 자동 유추)

STOCK_REQUIRED=['재고ID','부서코드','병원품목ID','기초재고','입고누계','출고누계','조정누계','현재고','재고단위','실사일','실사자','비고']
REQUEST_REQUIRED=['신청ID','신청일','부서코드','신청자사번','병원품목ID','신청수량','신청단위','처리상태','승인자','승인일','출고수량','출고일','비고']
REQUEST_CANCEL_STATUS='취소'
REQUEST_CANCEL_HEADERS=['취소자사번','취소일시','취소사유','대리취소대상사번']
REQUEST_CANCEL_SNAPSHOT_FIELDS=(
    '처리상태','신청일','부서코드','신청자사번','병원품목ID','신청수량','신청단위',
    '환산수량','재고기준단위','승인자','승인일','출고수량','출고일','수령자','수령일',
)
CHANGE_REQUIRED=['변경ID','발견일시','병원품목ID','Hira_코드','변경항목','기존값','신규값','적용일자','고시번호','상태','승인자','승인일시','반영일시','출처','비고']

# Passwords: PBKDF2-SHA256, unique random salts, no plaintext PIN storage.
ITERATIONS=260000

def make_pin(pin):
    if not re.fullmatch(r'\d{6,12}',pin): raise ValueError('PIN은 숫자 6~12자리여야 합니다.')
    salt=secrets.token_hex(16)
    digest=hashlib.pbkdf2_hmac('sha256',pin.encode(),bytes.fromhex(salt),ITERATIONS).hex()
    return digest,salt

def verify_pin(user,pin):
    digest,salt=user.get('PIN해시',''),user.get('PIN솔트','')
    if not digest or not salt: return False
    try:
        computed=hashlib.pbkdf2_hmac('sha256',pin.encode(),bytes.fromhex(salt),ITERATIONS)
        return hmac.compare_digest(computed,bytes.fromhex(digest))
    except (ValueError,TypeError): return False

def employees():
    headers,rows=load('Emp');require_columns(headers,EMP_REQUIRED,'Emp');return headers,rows

def departments():
    h,rows=load('Dept');require_columns(h,DEPT_REQUIRED,'Dept');return h,rows

def catalog():
    h,rows=load('Hospital_Master');require_columns(h,MASTER_REQUIRED,'Hospital_Master');return h,rows

def department_options(user, include_all=False, *, fresh=False):
    if fresh:
        h,depts=sheet_data('Dept');require_columns(h,DEPT_REQUIRED,'Dept')
    else:
        _,depts=departments()
    names={r['부서명']:r['부서코드'] for r in depts if active(r.get('사용여부'))}
    if user.get('권한','').upper()=='MASTER' and not st.session_state.get('preview_user'): return names
    allowed=[x.strip() for x in user.get('관리부서','').split(',') if x.strip()]
    if '전체' in allowed: return names
    if not allowed and user.get('소속부서') in names: allowed=[user['소속부서']]
    return {name:code for name,code in names.items() if name in allowed or code in allowed}

def workflow_principal(user):
    """Revalidate login and selected USER before any delegated write."""
    _, rows=sheet_data('Emp')
    login=next((r for r in rows if r['사번']==st.session_state.get('employee_id') and active(r.get('사용여부'))),None)
    if not login:raise PermissionError('로그인 권한이 변경되었습니다.')
    if user['사번']==login['사번']:
        if login.get('권한','').upper()=='MASTER' and st.session_state.get('hm_user_mode'):
            raise PermissionError('USER 업무 화면에서 MASTER 본인으로 저장할 수 없습니다.')
        if login.get('권한')!=user.get('권한'):raise PermissionError('권한이 변경되었습니다.')
        return login
    if login.get('권한','').upper()!='MASTER' or not st.session_state.get('hm_user_mode') or st.session_state.get('hm_acting_user')!=user['사번']:
        raise PermissionError('대리 업무 권한이 없습니다.')
    target=next((r for r in rows if r['사번']==user['사번'] and active(r.get('사용여부')) and r.get('권한','').upper()=='USER'),None)
    if not target:raise PermissionError('선택 직원의 권한이 변경되었습니다.')
    if st.session_state.get('hm_acting_dept') not in department_options(target):raise PermissionError('선택 직원의 부서 권한이 변경되었습니다.')
    return target


def delegated_memo(user,memo,action):
    actor=st.session_state.get('employee_id','')
    if actor!=user['사번']:
        return (memo+' | ' if memo else '')+f'[MASTER 대리{action}: {actor}]'
    return memo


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
    if strict and not unit: raise ValueError('관리단위 미설정 품목입니다. MASTER가 관리단위를 설정한 후 신청·재고처리할 수 있습니다.')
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


def show_pack(row):
    try:
        unit,base,factor=pack_details(row)
        return f'1 {unit} = {factor:,} {base}' if unit!=base else f'1 {unit} = 1 {base}'
    except ValueError:
        return '환산정보 확인 필요'


def item_label(r): return f"{r.get('병원품목ID','')} | {r.get('관리품명','')} | {r.get('관리규격','')}"

def date_only(value):
    return safe_str(value)[:10]


# Search normalized Korean/English names, manufacturer, size and code.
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

def search_items(rows, term, only_active=True, limit=300):
    tokens=[normalize(p) for p in term.split() if normalize(p)]
    fields=['병원품목ID','관리품명','관리규격','OCS_수가코드','OCS_표준코드','OCS_한글명','OCS_영문명',
            '업체_제품명','업체_규격','구입처명1','구입처명2','Hira_코드','Hira_품명','Hira_규격','Hira_제조회사','대분류','중분류','부서명']
    result=[]
    for r in rows:
        if only_active and not active(r.get('사용여부')):continue
        combined=' '.join(normalize(r.get(k,'')) for k in fields)
        if all(t in combined for t in tokens):
            result.append(r)
            if len(result)>=limit: break
    return result


def can_view_purchase_price(user):
    """USER 업무 화면에는 구입단가를 표 데이터에도 포함하지 않는다."""
    return (safe_str(user.get('권한')).upper()=='MASTER'
            and not st.session_state.get('preview_user')
            and not st.session_state.get('hm_user_mode'))


def catalog_amount(value):
    from decimal import Decimal, InvalidOperation
    raw=safe_str(value)
    if raw in ('','-','—'):return '—'
    try:
        amount=Decimal(re.sub(r'[\s,₩원]','',raw))
        if not amount.is_finite():return '—'
        shown=format(amount,',f')
        return shown.rstrip('0').rstrip('.') if '.' in shown else shown
    except InvalidOperation:
        return raw


def catalog_display_columns(user):
    columns={'품명':400,'규격':130,'단위':48,'포장':52,'사용부서':120,'구입처':105}
    if can_view_purchase_price(user):columns['구입단가']=85
    columns.update({'HIRA 상한가':100,'적용일자':100,'분류':130})
    return columns


def catalog_display_record(item,user):
    departments_text='전부서' if all_departments(item.get('부서명')) else ', '.join(
        dict.fromkeys(x.strip() for x in re.split(r'[,，;\n]',safe_str(item.get('부서명'))) if x.strip()))
    record={'품명':item.get('관리품명',''),'규격':item.get('관리규격',''),
            '단위':item.get('관리단위',''),'포장':item.get('관리단위당수량',''),
            '사용부서':departments_text or '—',
            '구입처':' / '.join(dict.fromkeys(safe_str(item.get(k)) for k in ('구입처명1','구입처명2') if safe_str(item.get(k))))}
    if can_view_purchase_price(user):record['구입단가']=catalog_amount(item.get('업체_단가'))
    record.update({'HIRA 상한가':catalog_amount(item.get('Hira_상한금액')),
                   '적용일자':hira_normalized_date(item.get('Hira_적용일자','')),
                   '분류':' / '.join(dict.fromkeys(safe_str(item.get(k)) for k in ('대분류','중분류') if safe_str(item.get(k))))})
    return record


def catalog_display_config(user):
    hints={'품명':'전체 품명은 행을 선택해 상세정보에서 확인할 수 있습니다.',
           '포장':'관리단위 1개에 포함된 수량',
           '사용부서':'이 품목을 사용하는 부서 또는 부서 그룹',
           '구입단가':'병원 구입단가 · MASTER 업무 화면에만 표시',
           'HIRA 상한가':'병원 DB에 등록된 심평원 상한금액',
           '적용일자':'병원 DB에 등록된 HIRA 상한가 적용일자',
           '분류':'대분류 / 중분류'}
    return {name:st.column_config.TextColumn(name,width=width,help=hints.get(name))
            for name,width in catalog_display_columns(user).items()}


def selection_table(items,key):
    if not items: st.info('검색된 품목이 없습니다.');return None
    show=['병원품목ID','관리품명','관리규격','관리단위','대분류','중분류','OCS_수가코드','OCS_표준코드','Hira_코드','Hira_상한금액','사용여부']
    df=pd.DataFrame([{x:r.get(x,'') for x in show} for r in items]);
    event=st.dataframe(df,hide_index=True,use_container_width=True,height=360,on_select='rerun',selection_mode='single-row',key=key)
    indexes=event.selection.rows
    return items[indexes[0]] if indexes and indexes[0]<len(items) else None

def centered_metric(container, label, value):
    container.markdown(
        '<div class="hm-stat"><div class="hm-stat-label">'
        + escape(str(label)) + '</div><div class="hm-stat-value">'
        + escape(str(value)) + '</div></div>',
        unsafe_allow_html=True,
    )


def render_style():
    st.markdown("""
    <style>
    html {scrollbar-gutter:stable;}
    .block-container {max-width: 1760px; padding-top: 3.6rem!important; padding-bottom: 1.8rem;}
    h1 {font-size: 1.45rem !important; margin-bottom: .35rem !important;}
    [data-testid="stDataFrame"] {font-size:12px!important;}
    [data-testid="stMain"] [role="radiogroup"] label p{font-size:13px!important;}
    [data-testid="stMain"] [data-testid="stDataFrame"]{max-width:100%;}
    .hm-stat {width:100%; text-align:center; padding:2px 0; line-height:1.35;}
    .hm-stat-label {font-size:.85rem; font-weight:500; text-align:center; margin-bottom:4px;}
    .hm-stat-value {font-size:1.45rem; font-weight:700; text-align:center; font-variant-numeric:tabular-nums;}
    [data-testid="stMain"] [role="radiogroup"] {gap:.4rem!important;flex-wrap:wrap!important;}
    [data-testid="stMain"] [role="radiogroup"] label {padding:.35rem .65rem!important;border-radius:7px!important;background:#f5f8fc!important;border:1px solid #dce5f0!important;}
    h2 {font-size: 1.18rem !important;}
    h3 {font-size: 1.03rem !important;}
    div[data-testid="stAlert"] {font-size: .94rem;}
    div[data-testid="stSidebar"] div[data-testid="stVerticalBlock"] {gap: .20rem;}
    [data-testid="stSidebar"] [data-testid="stImage"] img {object-fit:contain!important;object-position:center center!important;max-width:100%!important;height:auto!important;}
    [data-testid="stSidebar"] [data-testid="stSidebarUserContent"] {padding-top:0!important;}
    [data-testid="stSidebar"] [data-testid="stDivider"] {margin:0!important;padding:0!important;}
    [data-testid="stSidebar"] hr {margin:.35rem 0!important;}
    [data-testid="stSidebar"] [data-testid="stMarkdownContainer"]:has(> hr) {margin:0!important;padding:0!important;}
    [data-testid="stSidebar"] [data-testid="stElementContainer"]:has(hr) {margin:0!important;padding:0!important;min-height:0!important;}

    [data-testid="stMain"] [data-testid="stVerticalBlock"] {scroll-margin-top:1.5rem;}
    /* Keep section navigation clear of Streamlit's floating toolbar. */
    [data-testid="stMain"] [class*="st-key-hm_section_tab_"] {
        scroll-margin-top:5rem!important;
        padding-top:2px!important;
        overflow:visible!important;
    }
    /* Consistent high-contrast, spaced tab-style navigation buttons. */
    [data-testid="stMain"] [class*="st-key-hm_section_tab_"] button {
        width:100%!important;min-height:57px!important;
        font-size:18px!important;font-weight:750!important;
        line-height:1.35!important;white-space:normal!important;
        word-break:keep-all!important;padding:12px 18px!important;
        border-radius:12px!important;border:2px solid #cbd8e7!important;
        background:#f0f5fb!important;color:#264766!important;
        box-shadow:0 2px 5px rgba(20,52,90,.06)!important;
    }
    [data-testid="stMain"] [class*="st-key-hm_section_tab_active_"] button {
        background:#e7f1ff!important;color:#144f83!important;
        border-color:#2475b8!important;box-shadow:inset 0 -4px 0 #2475b8!important;
    }
    [data-testid="stMain"] [class*="st-key-hm_section_tab_"] button:hover {
        border-color:#2879bc!important;background:#e7f1fc!important;
    }
    /* Keyboard/mouse focus must not resemble the persistent selected tab. */
    [data-testid="stMain"] [class*="st-key-hm_section_tab_"]:not([class*="st-key-hm_section_tab_active_"]) button:focus,
    [data-testid="stMain"] [class*="st-key-hm_section_tab_"]:not([class*="st-key-hm_section_tab_active_"]) button:focus-visible {
        background:#f0f5fb!important;color:#264766!important;
        border-color:#cbd8e7!important;box-shadow:none!important;
    }
    [data-testid="stMain"] [class*="st-key-hm_section_tab_"] button p {
        font-size:18px!important;font-weight:750!important;color:inherit!important;
        white-space:normal!important;word-break:keep-all!important;
    }
    @media(max-width:1100px) {
      [data-testid="stMain"] [class*="st-key-hm_section_tab_"] button,
      [data-testid="stMain"] [class*="st-key-hm_section_tab_"] button p {font-size:15px!important;}
    }
    /* Desktop left menu: full-width real buttons, same dimensions as logout. */
    [data-testid="stSidebar"] [class*="st-key-hm_nav_normal_"] button,
    [data-testid="stSidebar"] [class*="st-key-hm_nav_selected_"] button {
        width:100%!important;min-height:36px!important;
        justify-content:flex-start!important;text-align:left!important;
        padding:6px 12px!important;border-radius:8px!important;
        border:1px solid #d8e1eb!important;background:#ffffff!important;
        color:#203850!important;font-size:14px!important;font-weight:600!important;
        box-shadow:none!important;transition:all .12s ease!important;
    }
    [data-testid="stSidebar"] [class*="st-key-hm_nav_normal_"] button:hover {
        background:#f3f7fc!important;border-color:#9fbcd9!important;
    }
    [data-testid="stSidebar"] [class*="st-key-hm_nav_selected_"] button {
        background:#eaf3ff!important;border:1px solid #367cba!important;
        color:#17466f!important;font-weight:750!important;
        box-shadow:inset 3px 0 0 #367cba!important;
    }
    [data-testid="stSidebar"] [class*="st-key-hm_nav_normal_"] button p,
    [data-testid="stSidebar"] [class*="st-key-hm_nav_selected_"] button p {
        text-align:left!important;font-size:14px!important;
    }
    [data-testid="stSidebar"] {min-width:250px!important;max-width:290px!important;}
    /* Constrain login photo independently of the visitor's display resolution. */
    .hm-login-photo {width:100%;display:flex;justify-content:center;align-items:center;min-height:200px;}
    .hm-login-photo img {display:block;max-width:100%;width:auto;height:auto;max-height:min(58vh,520px);object-fit:contain;border-radius:8px;}
    .hm-login-heading {font-size:clamp(20px,1.6vw,26px);font-weight:750;margin:0 0 10px;}
    .hm-login-description {display:flex;flex-wrap:wrap;align-items:baseline;gap:7px 18px;margin:0 0 11px;line-height:1.5;}
    .hm-login-label {font-weight:750;font-size:15px;white-space:nowrap;}
    .hm-login-help {font-size:12px;color:#718096;}
    @media (max-width:1000px) {
        .block-container {padding-left:1.1rem;padding-right:1.1rem;padding-top:3.3rem!important;}
        .hm-login-photo img {max-height:42vh;}
    }
    .hm-head-title {font-size:1.45rem;font-weight:730;line-height:1.3;letter-spacing:-.035em;}
    .hm-head-note {font-size:.87rem;color:gray;margin-top:.25rem;}
    .hm-caption {font-size:.85rem;color:gray;}
    /* Unified action bar: clearly readable without opening new pages. */
    [data-testid="stRadio"]:has([aria-label="업무 선택"]) [role="radiogroup"]{gap:10px!important;}
    [data-testid="stRadio"]:has([aria-label="업무 선택"]) [role="radiogroup"] label{padding:10px 15px!important;min-height:45px!important;}
    [class*="st-key-hm_toolbar"] [role="radiogroup"] {gap:4px!important;flex-wrap:nowrap!important;}
    [class*="st-key-hm_toolbar"] [role="radiogroup"] label {padding:5px 8px!important;white-space:nowrap!important;}
    [class*="st-key-hm_toolbar"] button {min-height:38px!important;}
    </style>
    """, unsafe_allow_html=True)


@st.cache_data(show_spinner=False)
def padded_logo(path: str) -> bytes:
    """진료현황 앱과 동일한 로고 보호 여백. 원본 픽셀은 자르지 않습니다."""
    with Image.open(path) as image:
        image = image.convert("RGBA")
        margin = round(max(image.size) * .16)
        canvas = Image.new("RGBA", (image.width + 2 * margin, image.height + 2 * margin), (255, 255, 255, 255))
        canvas.alpha_composite(image, (margin, margin))
        buffer = BytesIO()
        canvas.convert("RGB").save(buffer, format="PNG")
        return buffer.getvalue()


def show_logo(path: Path, width: int, *, centered: bool = False):
    """고정 캔버스 안에 contain 비율로 표시해 상하단 잘림 방지."""
    if not path.is_file():
        st.markdown("**HISMEDI HOSPITAL**")
        return
    encoded = base64.b64encode(padded_logo(str(path))).decode("ascii")
    align = "center" if centered else "left"
    st.markdown(
        f'<div style="display:flex;justify-content:{align};align-items:center;'
        f'width:100%;min-height:{int(width*1.05)}px;overflow:visible;margin:0 0 4px 0">'
        f'<img alt="HISMEDI HOSPITAL" src="data:image/png;base64,{encoded}" '
        f'style="width:{int(width)}px;max-width:100%;height:auto;display:block;'
        f'object-fit:contain;overflow:visible;clip-path:none"></div>',
        unsafe_allow_html=True,
    )


def render_header(subtitle: str = "병원 치료재료 · 부서별 물품관리"):
    left, right = st.columns([.8, 11.2], gap="medium", vertical_alignment="center")
    with left:
        if LOGO_FILE.is_file():
            show_logo(LOGO_FILE, 88)
        else:
            st.markdown("🏥")
    with right:
        st.markdown('<div class="hm-head-title">HISMEDI 치료재료 관리</div>'
                    f'<div class="hm-head-note">{subtitle}</div>', unsafe_allow_html=True)
    st.divider()


@st.cache_data(show_spinner=False)
def encoded_building(path: str) -> str:
    return base64.b64encode(Path(path).read_bytes()).decode("ascii")


def render_login_visual():
    """Responsive desktop login: the photo stays bounded on smaller monitors."""
    if BUILDING_FILE.is_file():
        image_col, form_col = st.columns([1, 1.05], gap="large", vertical_alignment="center")
        with image_col:
            st.markdown(
                '<div class="hm-login-photo"><img alt="히즈메디병원 외관" '
                'src="data:image/jpeg;base64,' + encoded_building(str(BUILDING_FILE)) + '"></div>',
                unsafe_allow_html=True,
            )
        return form_col
    return st.container()


def section_tab_buttons(section: str, labels: list[str]) -> str:
    """Clear, fully separated tabs using real Streamlit buttons (not fragile st.tabs CSS)."""
    state_key = f"hm_section_choice_{section}"
    if st.session_state.get(state_key) not in labels:
        st.session_state[state_key] = labels[0]
    # Leave a small safety gap above tabs on monitors with different scaling.
    st.markdown('<div style="height:16px;" aria-hidden="true"></div>', unsafe_allow_html=True)
    cols = st.columns(len(labels), gap="large")
    for index, (label, col) in enumerate(zip(labels, cols)):
        selected = st.session_state[state_key] == label
        with col:
            with st.container(key=f"hm_section_tab_{'active_' if selected else ''}{section}_{index}"):
                if st.button(label, key=f"hm_section_btn_{section}_{index}",
                             use_container_width=True):
                    if not selected:
                        # A Streamlit button already causes a rerun. Avoid a second
                        # rerun that can preserve a stale, clipped scroll position.
                        st.session_state[state_key] = label
                        # Update the active container on the same click; otherwise
                        # the newly selected page appears with the previous tab highlighted.
                        st.rerun()
    st.divider()
    return st.session_state[state_key]


def render_personal(user):
    st.subheader('내 정보')
    st.write(f"**이름:** {user['이름']}　　**부서:** {user['소속부서']}　　**권한:** {user['권한']}")
    if st.session_state.get('preview_user'): return
    with st.form('personal_pin'):
        old=st.text_input('현재 PIN',type='password')
        new=st.text_input('새 PIN',type='password')
        again=st.text_input('새 PIN 확인',type='password')
        pressed=st.form_submit_button('PIN 변경',type='primary')
    if pressed:
        try:
            _,fresh=sheet_data('Emp')
            current=next((r for r in fresh if r['사번']==user['사번']),None)
            if not current or not verify_pin(current,old):raise ValueError('현재 PIN이 맞지 않습니다.')
            if new!=again or new==old:raise ValueError('새 PIN 확인 또는 변경 여부를 확인하세요.')
            digest,salt=make_pin(new)
            headers,_=employees()
            set_fields('Emp',current,{'PIN해시':digest,'PIN솔트':salt,'변경필요':'N','최종수정일':now()},headers)
            st.session_state['forced_change']=False
            st.success('PIN을 변경했습니다.');st.rerun()
        except ValueError as exc: st.error(str(exc))
    if not st.session_state.get('forced_change') and user.get('권한','').upper()=='USER':render_staff_request(user)


def render_department_admin():
    must_master()
    st.subheader('부서 관리')
    h,rows=departments()
    st.dataframe(pd.DataFrame([{k:r.get(k,'') for k in DEPT_REQUIRED} for r in rows]),hide_index=True,use_container_width=True,height=350)
    opts=['[신규 부서]']+[f"{r['부서코드']} | {r['부서명']}" for r in rows]
    choice=st.selectbox('수정 대상',opts)
    target=None if choice==opts[0] else next(r for r in rows if r['부서코드']==choice.split(' | ')[0])
    with st.form('dept_form'):
        code=st.text_input('부서코드',value=target['부서코드'] if target else '',disabled=bool(target))
        group=st.text_input('그룹명',value=target.get('그룹명','') if target else '')
        name=st.text_input('부서명',value=target['부서명'] if target else '')
        status=st.selectbox('사용여부',['Y','N'],index=0 if not target or active(target.get('사용여부')) else 1)
        pressed=st.form_submit_button('부서 저장',type='primary')
    if pressed:
        try:
            must_master()
            if not re.fullmatch(r'D\d{3,5}',code):raise ValueError('부서코드는 D001 형식입니다.')
            if not group.strip() or not name.strip():raise ValueError('그룹명과 부서명이 필요합니다.')
            _,latest=sheet_data('Dept')
            if any(r['부서코드']==code and (not target or r['_row']!=target['_row']) for r in latest):raise ValueError('중복 부서코드입니다.')
            if any(r['부서명']==name and (not target or r['_row']!=target['_row']) for r in latest):raise ValueError('중복 부서명입니다.')
            data={'부서코드':code,'그룹명':group,'부서명':name,'사용여부':status}
            if target:
                fresh=next(r for r in latest if r['부서코드']==code)
                set_fields('Dept',fresh,data,h)
            else:append_fields('Dept',data,h)
            st.success('부서정보를 저장했습니다.');st.rerun()
        except (ValueError,PermissionError) as exc:st.error(str(exc))
    st.caption('삭제는 사용여부=N으로 처리하여 기존 재고·신청 기록을 보호합니다.')


def render_employee_admin():
    must_master()
    st.subheader('직원 관리')
    h,records=employees()
    display=['사번','이름','소속부서','관리부서','권한','사용여부']
    st.dataframe(pd.DataFrame([{k:r.get(k,'') for k in display} for r in records]),hide_index=True,use_container_width=True,height=320)
    choice=st.selectbox('대상 직원',['[신규 직원]']+[f"{r['사번']} | {r['이름']}" for r in records])
    target=None if choice=='[신규 직원]' else next(r for r in records if r['사번']==choice.split(' | ')[0])
    _,deps=departments();depnames=[x['부서명'] for x in deps if active(x['사용여부'])]
    with st.form('emp_edit'):
        eid=st.text_input('사번(6자리)',value=target['사번'] if target else '',disabled=bool(target))
        name=st.text_input('이름',value=target['이름'] if target else '')
        dept=st.selectbox('소속부서',depnames,index=depnames.index(target['소속부서']) if target and target['소속부서'] in depnames else 0)
        allowed=[x.strip() for x in target.get('관리부서','').split(',') if x.strip()] if target else []
        managed=st.multiselect('관리부서',depnames,default=[x for x in allowed if x in depnames])
        role=st.selectbox('권한',['USER','MASTER'],index=1 if target and target.get('권한','').upper()=='MASTER' else 0)
        status=st.selectbox('사용여부',['Y','N'],index=1 if target and not active(target.get('사용여부')) else 0)
        pressed=st.form_submit_button('직원 저장',type='primary')
    if pressed:
        try:
            must_master()
            if not re.fullmatch(r'\d{6}',eid):raise ValueError('사번은 숫자 6자리여야 합니다.')
            if not name.strip():raise ValueError('직원 이름을 입력하세요.')
            if eid==st.session_state.get('employee_id') and (role!='MASTER' or status=='N'):
                raise ValueError('로그인한 MASTER 자신의 권한을 해제할 수 없습니다.')
            _,latest=sheet_data('Emp')
            if not target and any(r['사번']==eid for r in latest):raise ValueError('중복 사번입니다.')
            data={'사번':eid,'이름':name,'소속부서':dept,'관리부서':','.join(managed),'권한':role,'사용여부':status,'최종수정일':now()}
            if target:
                current=next(r for r in latest if r['사번']==eid)
                data.pop('사번')
                set_fields('Emp',current,data,h)
            else:
                data['변경필요']='Y'
                append_fields('Emp',data,h)
            st.success('저장했습니다. 신규 직원은 아래에서 임시 PIN을 발급하세요.');st.rerun()
        except (ValueError,PermissionError) as exc:st.error(str(exc))
    st.divider();st.markdown('#### 임시 PIN 발급/초기화')
    choices={r['사번']:f"{r['이름']} ({r['사번']})" for r in records if active(r['사용여부'])}
    if choices:
        eid=st.selectbox('대상',list(choices),format_func=lambda x:choices[x])
        if st.button('임시 PIN 발급',type='primary'):
            try:
                must_master()
                pin=f"{secrets.randbelow(90000000)+10000000:08d}"
                digest,salt=make_pin(pin)
                hh,rr=sheet_data('Emp');record=next(r for r in rr if r['사번']==eid)
                set_fields('Emp',record,{'PIN해시':digest,'PIN솔트':salt,'변경필요':'Y','최종수정일':now()},hh)
                st.session_state.issued_pin=(eid,pin)
            except (ValueError,PermissionError) as exc:st.error(str(exc))
        if st.session_state.get('issued_pin'):
            st.warning('임시 PIN은 직원에게 직접 전달하고 화면을 닫아주세요.')
            st.code(f"사번 {st.session_state.issued_pin[0]} / PIN {st.session_state.issued_pin[1]}")
            if st.button('PIN 표시 지우기'):st.session_state.pop('issued_pin',None);st.rerun()
    st.caption('Emp의 PIN열은 사용하지 않습니다. PIN해시와 PIN솔트만 저장합니다.')


def render_catalog(user, *, embedded=False):
    if not embedded:
        st.subheader('병원 통합 품목조회')
    _,items=catalog()
    q=st.text_input('품목 통합검색',placeholder='병원품명 · OCS 코드 · 심평원코드 · 업체명 · 규격 · 제조사',key='unified_catalog_query')
    majors=sorted({r.get('대분류','') for r in items if r.get('대분류')})
    a,b,c=st.columns([1.4,1.5,1],gap='medium')
    major=a.selectbox('대분류',['전체']+majors,key='unified_major')
    middles=sorted({r.get('중분류','') for r in items if r.get('중분류') and (major=='전체' or r.get('대분류')==major)})
    middle=b.selectbox('중분류',['전체']+middles,key='unified_middle')
    only_active=c.checkbox('사용품목만',value=True,key='unified_active')
    found=search_items(items,q,only_active=only_active,limit=100000)
    if major!='전체':found=[r for r in found if r.get('대분류')==major]
    if middle!='전체':found=[r for r in found if r.get('중분류')==middle]
    st.caption(f'전체 {len(items):,}건 · 검색 결과 {len(found):,}건 (모두 표시)')
    table=pd.DataFrame([catalog_display_record(r,user) for r in found],columns=list(catalog_display_columns(user)))
    st.dataframe(table,hide_index=True,use_container_width=True,height=520,row_height=32,
        column_config=catalog_display_config(user))


def next_id(rows):
    numbers=[int(r['병원품목ID'][1:]) for r in rows if re.fullmatch(r'H\d+',r.get('병원품목ID',''))]
    return 'H'+str(max(numbers,default=0)+1).zfill(4)


MASTER_ITEM_EDITABLE_FIELDS = (
    '관리품명', '관리규격', '관리단위', '관리단위당수량', '재고기준단위',
    '대분류', '중분류', '사용여부', '부서명', '비고',
    '업체_제품명', '업체_규격', '업체_단가', '구입처명1', '구입처명2',
    'OCS_수가코드', 'OCS_표준코드', 'OCS_한글명', 'OCS_영문명',
)

def master_item_field_label(field):
    labels = {
        '관리품명': '품명', '관리규격': '관리규격', '관리단위당수량': '포장수량',
        '부서명': '사용부서', '업체_단가': '구입단가',
        '구입처명1': '구입처', '구입처명2': '추가 구입처',
        'Hira_상한금액': 'HIRA 상한가', 'Hira_적용일자': 'HIRA 적용일자',
    }
    return labels.get(field, field.replace('Hira_', 'HIRA ').replace('OCS_', 'OCS ').replace('업체_', '업체 '))

def master_item_pending_changes(selected, values):
    """Validate only edited cells so unrelated edits preserve legacy raw values."""
    from decimal import Decimal, InvalidOperation
    unknown = set(values) - set(MASTER_ITEM_EDITABLE_FIELDS)
    if unknown:
        raise ValueError('수정할 수 없는 항목이 포함되어 있습니다: ' + ', '.join(sorted(unknown)))
    changed = {}
    for field, raw in values.items():
        value = safe_str(raw)
        if value == safe_str(selected.get(field)):
            continue
        if field in ('관리단위', '재고기준단위', 'OCS_수가코드', 'OCS_표준코드'):
            value = value.upper()
        elif field == '관리단위당수량' and value:
            value = str(posint(value))
        elif field == '업체_단가' and value:
            cleaned = re.sub(r'[\s,₩원]', '', value)
            try:
                amount = Decimal(cleaned)
            except InvalidOperation:
                raise ValueError('구입단가는 0 이상의 숫자로 입력해 주세요.') from None
            if not amount.is_finite() or amount < 0:
                raise ValueError('구입단가는 0 이상의 숫자로 입력해 주세요.')
            value = format(amount, 'f')
            if '.' in value:
                value = value.rstrip('0').rstrip('.')
        elif field == '사용여부':
            value = value.upper()
            if value not in ('Y', 'N'):
                raise ValueError('사용여부는 Y 또는 N으로 지정해 주세요.')
        elif field == '부서명':
            value = canonical_departments(sorted(department_tags(value)))
        if value != safe_str(selected.get(field)):
            changed[field] = value
    if '관리품명' in changed and not changed['관리품명']:
        raise ValueError('품명을 입력해 주세요.')
    return changed

def save_master_item_changes(selected, values, reason=''):
    """Save a sparse MASTER edit using fresh records and the original snapshot."""
    must_master()
    changed = master_item_pending_changes(selected, values)
    if not changed:
        return {}
    with catalog_write_lock():
        headers, rows = sheet_data('Hospital_Master')
        require_columns(headers, list(changed), 'Hospital_Master')
        item_id = safe_str(selected.get('병원품목ID'))
        matches = [r for r in rows if safe_str(r.get('병원품목ID')) == item_id]
        if not item_id or len(matches) != 1:
            raise ValueError('품목 식별정보를 확인할 수 없습니다. 다시 조회해 주세요.')
        current = matches[0]
        pack_fields = {'관리단위', '재고기준단위', '관리단위당수량'}
        checked_fields = set(changed)
        if checked_fields & pack_fields:
            checked_fields |= pack_fields & set(headers)
        if reason.strip() and '비고' in headers:
            checked_fields.add('비고')
        if any(safe_str(current.get(k)) != safe_str(selected.get(k)) for k in checked_fields):
            raise ValueError('수정하려는 항목이 다른 곳에서 변경되었습니다. 다시 조회한 후 저장해 주세요.')
        candidate = {**current, **changed}
        if not safe_str(candidate.get('관리품명')):
            raise ValueError('품명을 입력해 주세요.')
        if 'OCS_수가코드' in changed and changed['OCS_수가코드']:
            code = changed['OCS_수가코드'].upper()
            if any(safe_str(r.get('OCS_수가코드')).upper() == code
                   and safe_str(r.get('병원품목ID')) != item_id for r in rows):
                raise ValueError('동일 OCS 수가코드가 다른 품목에 등록되어 있습니다.')
        if set(changed) & pack_fields:
            pack_details(candidate, strict=True)
            _, stock = sheet_data('Hospital_Stock')
            _, requests = sheet_data('Hospital_Request')
            if any(safe_str(r.get('병원품목ID')) == item_id
                   for r in stock + requests + movement_rows()[1]):
                raise ValueError('재고·신청·이동 이력이 있는 품목의 단위와 포장수량은 바로 변경할 수 없습니다. 기존 이력을 확인해 주세요.')
        if reason.strip():
            if '비고' not in headers:
                raise ValueError('수정 사유를 저장할 비고 항목이 없습니다.')
            note = safe_str(candidate.get('비고'))
            changed['비고'] = (note + ' | ' if note else '') + '수정사유: ' + reason.strip()
        if '수정자' in headers:
            changed['수정자'] = st.session_state.employee_id
        if '수정일' in headers:
            changed['수정일'] = now()
        must_master()
        set_fields('Hospital_Master', current, changed, headers)
        return changed


def render_master_item_fields(item, fields, *, raw_names=False):
    records = []
    for field in fields:
        if field == '_row':continue
        value = safe_str(item.get(field)) or '—'
        if not raw_names:
            if field in ('업체_단가','Hira_상한금액'):value=catalog_amount(item.get(field))
            elif field in ('Hira_적용일자','Hira_종료일자','Hira_최초등재일'):value=hira_normalized_date(item.get(field)) or '—'
        records.append({'항목':field if raw_names else master_item_field_label(field),'값':value})
    if not records:
        st.caption('등록된 항목이 없습니다.')
        return
    st.dataframe(pd.DataFrame(records), hide_index=True, use_container_width=True,
                 height=min(520, 38 + 35 * len(records)),
                 column_config={'항목': st.column_config.TextColumn('항목', width=170),
                                '값': st.column_config.TextColumn('값', width='large')})

def render_master_item_editor(selected, headers=None):
    must_master()
    if headers is None:
        headers, _ = catalog()
    headers = [h for h in headers if h and h != '_row']
    item_id = safe_str(selected.get('병원품목ID'))
    editable = [f for f in MASTER_ITEM_EDITABLE_FIELDS if f in headers]
    revision = hashlib.sha256(json.dumps(
        {f: safe_str(selected.get(f)) for f in headers}, ensure_ascii=False, sort_keys=True
    ).encode()).hexdigest()[:16]
    prefix = 'hm_item_edit_' + item_id + '_' + revision
    previous_key = 'hm_item_edit_revision_' + item_id
    if st.session_state.get(previous_key) not in (None, revision):
        st.info('등록정보가 갱신되었습니다. 현재 내용을 확인한 후 수정해 주세요.')
    st.session_state[previous_key] = revision
    st.subheader(safe_str(selected.get('관리품명')) or '품목 상세')
    st.caption(f'품목ID {item_id} · {show_pack(selected)}')
    st.caption('기본·사용부서, 업체·구입처, OCS 정보를 수정한 뒤 아래 저장 버튼을 누르세요.')
    values = {}
    code = safe_str(selected.get('Hira_코드') or selected.get('OCS_표준코드'))
    official_key = 'hm_item_official_' + item_id + '_' + code
    with st.form(prefix):
        basic_tab, vendor_tab, ocs_tab, hira_tab, all_tab = st.tabs(
            ['기본·사용부서', '업체·구입처', 'OCS 코드', '심평원 정보', '전체 등록정보'])
        with basic_tab:
            if '관리품명' in editable:
                values['관리품명'] = st.text_input('품명 *', value=safe_str(selected.get('관리품명')), key=prefix+'_name')
            a, b = st.columns([3, 1])
            if '관리규격' in editable:
                values['관리규격'] = a.text_input('관리규격', value=safe_str(selected.get('관리규격')), key=prefix+'_spec')
            if '관리단위' in editable:
                values['관리단위'] = b.text_input('관리단위', value=safe_str(selected.get('관리단위')), help='예: EA, BOX, PACK, SET', key=prefix+'_unit')
            a, b = st.columns(2)
            if '관리단위당수량' in editable:
                values['관리단위당수량'] = a.text_input('포장수량', value=safe_str(selected.get('관리단위당수량')),
                    help='예: 1 BOX에 24 EA이면 24. 부서 재고수량이 아닙니다.', key=prefix+'_factor')
            if '재고기준단위' in editable:
                values['재고기준단위'] = b.text_input('재고기준단위', value=safe_str(selected.get('재고기준단위')),
                    help='현재 재고를 집계하는 낱개 단위입니다.', key=prefix+'_base')
            a, b, c = st.columns([2, 2, 1])
            for container, field in ((a, '대분류'), (b, '중분류')):
                if field in editable:
                    values[field] = container.text_input(field, value=safe_str(selected.get(field)), key=prefix+'_'+field)
            if '사용여부' in editable:
                initial = safe_str(selected.get('사용여부'))
                options = list(dict.fromkeys([initial, 'Y', 'N']))
                values['사용여부'] = c.selectbox('사용여부', options, index=0,
                    format_func=lambda value: {'Y':'사용 (Y)', 'N':'사용중지 (N)', '':'미지정'}.get(value,value), key=prefix+'_active')
            if '부서명' in editable:
                _, dept_rows = departments()
                prior = department_tags(selected.get('부서명'))
                options = ['전부서'] + sorted({safe_str(r.get('부서명')) for r in dept_rows
                    if active(r.get('사용여부')) and safe_str(r.get('부서명'))} |
                    {safe_str(r.get('그룹명')) for r in dept_rows if safe_str(r.get('그룹명'))} | prior)
                options = list(dict.fromkeys(options))
                assigned = st.multiselect('사용부서', options, default=sorted(prior), key=prefix+'_departments',
                    help='여러 부서를 선택할 수 있습니다. 기존 부서·그룹 지정도 유지됩니다.')
                values['부서명'] = safe_str(selected.get('부서명')) if set(assigned) == prior else canonical_departments(assigned)
            if '비고' in editable:
                values['비고'] = st.text_area('관리 비고', value=safe_str(selected.get('비고')), key=prefix+'_note', height=90)
        with vendor_tab:
            present = [f for f in ('업체_제품명','업체_규격','업체_단가','구입처명1','구입처명2') if f in editable]
            if not present:
                st.caption('현재 등록정보에 업체·구입처 항목이 없습니다.')
            for field in present:
                values[field] = st.text_input(master_item_field_label(field), value=safe_str(selected.get(field)),
                    key=prefix+'_'+field, help='쉼표가 있는 금액도 입력할 수 있습니다.' if field == '업체_단가' else None)
        with ocs_tab:
            st.caption('병원에 등록된 연결정보를 수정합니다. OCS 프로그램의 원본은 별도로 관리됩니다.')
            st.text_input('병원품목ID', value=item_id, disabled=True, key=prefix+'_id')
            for field in ('OCS_수가코드','OCS_표준코드','OCS_한글명','OCS_영문명'):
                if field in editable:
                    values[field] = st.text_input(master_item_field_label(field), value=safe_str(selected.get(field)), key=prefix+'_'+field)
            if 'Hira_코드' in headers:
                st.text_input('HIRA 코드', value=safe_str(selected.get('Hira_코드')), disabled=True, key=prefix+'_hira_code')
        with hira_tab:
            render_master_item_fields(selected, [f for f in headers if f.startswith('Hira_')])
            st.caption('병원에 등록된 심평원 정보입니다. 상한가 변경은 상한가 변경관리에서 확인·승인합니다.')
            lookup_slot = st.container()
            official_container = st.container()
        with all_tab:
            st.caption('추가 등록항목과 등록·수정 이력을 포함한 전체 정보입니다.')
            render_master_item_fields(selected, headers, raw_names=True)
        reason = st.text_input('수정 사유 (선택)', key=prefix+'_reason') if '비고' in headers else ''
        save = st.form_submit_button('수정내용 저장', type='primary', use_container_width=True)
        with lookup_slot:
            lookup = st.form_submit_button('심평원 최신 공식정보 조회', disabled=not bool(code))
    if lookup:
        try:
            st.session_state[official_key] = official_lookup(code)
        except Exception as exc:
            st.session_state.pop(official_key, None)
            with official_container:
                st.error('공식 조회 실패: ' + str(exc)[:150])
    if official_key in st.session_state:
        with official_container:
            st.caption('최신 공식 조회 결과')
            st.dataframe(hira_result_frame(st.session_state[official_key]), hide_index=True, use_container_width=True)
    if save:
        try:
            changed = save_master_item_changes(selected, values, reason)
            if not changed:
                st.info('변경된 내용이 없습니다.')
            else:
                st.success(f'{item_id} 수정 완료')
                st.rerun()
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
    if active(selected.get('사용여부')):
        with st.expander('품목 사용중지', expanded=False):
            st.caption('기존 재고·신청 이력을 보존하고 사용여부를 N으로 변경합니다.')
            confirm = st.checkbox(f'{item_id} 사용중지 확인', key=prefix+'_disable_confirm')
            if st.button('선택 품목 사용중지', disabled=not confirm, key=prefix+'_disable'):
                try:
                    save_master_item_changes(selected, {'사용여부':'N'})
                    st.success('사용중지 처리했습니다. 기존 기록은 유지됩니다.')
                    st.rerun()
                except (ValueError, PermissionError) as exc:
                    st.error(str(exc))


def render_master_catalog(preselected=None, *, create_new=False):
    must_master()
    st.subheader('MASTER 품목관리')
    h, items = catalog()
    mode = ('신규 품목 등록' if create_new else '기존 품목 조회·수정') if preselected is not None or create_new else st.radio('작업 선택', ['기존 품목 조회·수정', '신규 품목 등록'], horizontal=True, key='master_catalog_mode')
    if mode == '기존 품목 조회·수정':
        if preselected is not None:
            selected = next((r for r in items if r.get('병원품목ID') == preselected.get('병원품목ID')), None)
            if selected is None:
                st.warning('선택 품목을 찾을 수 없습니다. 다시 선택해 주세요.')
                return
        else:
            st.caption('품목 검색 → 표에서 한 행 선택 → 바로 수정하거나 사용중지')
            c1, c2 = st.columns([5, 1.2])
            with c1:
                query = st.text_input('품목 검색', placeholder='품명 · 규격 · OCS 코드 · 심평원 코드 · 업체명',
                                      key='master_catalog_query')
            with c2:
                include_disabled = st.checkbox('사용중지 포함', value=False, key='master_show_disabled')
            candidates = search_items(items, query, only_active=not include_disabled, limit=10000)
            maj_filter,mid_filter=st.columns(2)
            majors=sorted({r.get('대분류','') for r in candidates if r.get('대분류')})
            maj=maj_filter.selectbox('대분류',['전체']+majors,key='master_major')
            if maj!='전체':candidates=[r for r in candidates if r.get('대분류')==maj]
            middles=sorted({r.get('중분류','') for r in candidates if r.get('중분류')})
            mid=mid_filter.selectbox('중분류',['전체']+middles,key='master_middle')
            if mid!='전체':candidates=[r for r in candidates if r.get('중분류')==mid]
            st.caption(f'검색 결과 {len(candidates):,}건 · 전체 표시')
            selected = selection_table(candidates,
                'master_catalog_table_'+hashlib.sha256((query+'|'+str(include_disabled)+'|'+maj+'|'+mid).encode()).hexdigest()[:12])
            if selected is None:
                st.info('수정할 품목의 표 행을 클릭하세요.')
                return
        render_master_item_editor(selected, headers=h)
        return
    render_registration_body()

# Inventory is identified exclusively by hospital item ID, not HIRA code.
def load_inventory():
    h,rows=load('Hospital_Stock');require_columns(h,STOCK_REQUIRED,'Hospital_Stock');return h,rows

def load_requests():
    h,rows=load('Hospital_Request');require_columns(h,REQUEST_REQUIRED,'Hospital_Request');return h,rows


def request_cancel_departments(user, *, fresh=False):
    deps=department_options(user,fresh=fresh)
    if st.session_state.get('hm_user_mode') and user.get('사번')!=st.session_state.get('employee_id'):
        selected=st.session_state.get('hm_acting_dept')
        return {selected:deps[selected]} if selected in deps else {}
    return deps


def request_cancel_allowed(row, user, *, departments_map=None):
    """Display eligibility only; saving separately rechecks the live user and row."""
    if st.session_state.get('preview_user') or row.get('처리상태')!='신청':return False
    role=safe_str(user.get('권한')).upper()
    if role=='MASTER':return not st.session_state.get('hm_user_mode')
    if role!='USER' or not safe_str(user.get('사번')):return False
    deps=request_cancel_departments(user) if departments_map is None else departments_map
    return (row.get('신청자사번')==user['사번'] and row.get('부서코드') in deps.values())


def cancel_pending_requests(user, selected_rows, reason):
    """Cancel an entire validated selection; preserve all original request cells."""
    require_real_session_write()
    reason=safe_str(reason)
    if not reason or len(reason)>300:
        raise ValueError('취소 사유를 1~300자로 입력해 주세요.')
    selected=list(selected_rows)
    ids=[safe_str(r.get('신청ID')) for r in selected]
    if not ids or any(not rid for rid in ids) or len(ids)!=len(set(ids)):
        raise ValueError('취소할 신청을 다시 선택해 주세요. 신청ID가 없거나 중복되었습니다.')
    with request_write_lock():
        principal=workflow_principal(user)
        if safe_str(principal.get('권한')).upper()=='MASTER':must_master()
        permitted=request_cancel_departments(principal,fresh=True)
        headers,rows=sheet_data('Hospital_Request')
        require_columns(headers,REQUEST_REQUIRED,'Hospital_Request')
        live_ids=[safe_str(r.get('신청ID')) for r in rows]
        if any(not rid for rid in live_ids) or len(live_ids)!=len(set(live_ids)):
            raise ValueError('신청ID가 없거나 중복된 기록이 있습니다. MASTER가 확인한 후 다시 처리해 주세요.')
        by_id={safe_str(r.get('신청ID')):r for r in rows}
        targets=[]
        for snapshot,rid in zip(selected,ids):
            latest=by_id.get(rid)
            if latest is None or latest.get('처리상태')!='신청':
                raise ValueError('선택한 신청의 상태가 변경되었습니다. 취소하지 않았으니 목록을 새로고침해 주세요.')
            if not request_cancel_allowed(latest,principal,departments_map=permitted):
                raise PermissionError('본인의 담당부서 내 신청대기 건만 취소할 수 있습니다. 다른 신청은 MASTER에게 요청하세요.')
            if any(safe_str(latest.get(field))!=safe_str(snapshot.get(field))
                   for field in REQUEST_CANCEL_SNAPSHOT_FIELDS):
                raise ValueError('선택한 신청의 수량 또는 내용이 변경되었습니다. 다시 확인한 후 취소해 주세요.')
            targets.append(latest)
        # Optional audit columns are created only after every selected row validates.
        # Header cells and cancellation cells are written together, without rewriting rows.
        updated_headers=list(headers);ops=[]
        for field in REQUEST_CANCEL_HEADERS:
            if field not in updated_headers:
                updated_headers.append(field)
                ops.append({'range':f'{colref(len(updated_headers))}1','values':[[field]]})
        actor=safe_str(st.session_state.get('employee_id'))
        stamp=now()
        values={'처리상태':REQUEST_CANCEL_STATUS,'취소자사번':actor,'취소일시':stamp,
                '취소사유':reason,'대리취소대상사번':principal['사번'] if actor!=principal['사번'] else ''}
        for row in targets:
            for field,value in values.items():
                ops.append({'range':f'{colref(updated_headers.index(field)+1)}{row["_row"]}',
                            'values':[[value]]})
        sheet=ws('Hospital_Request')
        if len(updated_headers)>sheet.col_count:
            sheet.add_cols(len(updated_headers)-sheet.col_count)
        sheet.batch_update(ops,value_input_option='RAW')
    refresh()
    return len(targets)


def receipt_totals(request_rows):
    """Confirmed receipts are counted once by unique request ID, never added again to Stock."""
    totals=defaultdict(int); seen=set()
    for r in request_rows:
        if r.get('처리상태') != '수령완료': continue
        rid=safe_str(r.get('신청ID'))
        if not rid or rid in seen: raise ValueError('수령완료 신청ID 누락/중복: 재고 집계를 중단합니다.')
        seen.add(rid)
        qty=posint(r.get('출고수량') or r.get('신청수량'))
        factor=posint(r.get('환산수량') or '1')
        totals[(r.get('부서코드'),r.get('병원품목ID'))] += qty*factor
    return totals


def manual_stock(row):
    if not row:return 0
    try:return int(safe_str(row.get('현재고','0')).replace(',','') or '0')
    except ValueError:raise ValueError('저장된 재고수량의 숫자 형식을 확인하세요.')


def current_stock(row, receipts=0):
    """Available quantity = manual adjustment baseline + received requests."""
    return manual_stock(row)+int(receipts)


MOVEMENT_HEADERS=['이력ID','처리일시','부서코드','병원품목ID','구분','변동수량','재고단위','처리전재고','처리후재고','처리자사번','비고']


def movement_rows(*, required=False, fresh=False):
    try:
        h,rows=(sheet_data if fresh else load)('Hospital_Movement')
        require_columns(h,MOVEMENT_HEADERS,'Hospital_Movement')
        return h,rows
    except WorksheetNotFound:
        if required:raise ValueError('Hospital_Movement 시트와 헤더를 먼저 추가하세요.')
        return [],[]


def stock_totals(stock_rows, request_rows, movements=None):
    receipts=receipt_totals(request_rows)
    totals={}
    for r in stock_rows:
        k=(r['부서코드'],r['병원품목ID'])
        if k in totals:raise ValueError('중복 부서재고: '+str(k))
        totals[k]=manual_stock(r)
    for k,qty in receipts.items():totals[k]=totals.get(k,0)+qty
    seen=set()
    for r in (movement_rows()[1] if movements is None else movements):
        rid=r.get('이력ID');k=(r['부서코드'],r['병원품목ID'])
        if not rid or rid in seen:raise ValueError('재고 이력ID 누락/중복')
        seen.add(rid)
        totals[k]=totals.get(k,0)+int(r['변동수량'])
    return totals


def full_catalog_picker(items, key_prefix, *, caption="품목을 선택하세요.", only_active=True, department_name=''):
    """Unified full-catalog picker for orders, history and inventory.

    Read-only selection; all matching records are visible, even when search is empty.
    Keep the stable H identifier to distinguish shared HIRA codes and different sizes.
    """
    q=st.text_input('품목 검색', placeholder='품명 · 규격 · 업체명 · OCS/심평원 코드', key=key_prefix+'_search')
    a,b,c=st.columns([1.2,1.3,.9],gap='medium')
    major_options=sorted({r.get('대분류','') for r in items if r.get('대분류')})
    major=a.selectbox('대분류',['전체']+major_options,key=key_prefix+'_major')
    middle_options=sorted({r.get('중분류','') for r in items if r.get('중분류') and (major=='전체' or r.get('대분류')==major)})
    middle=b.selectbox('중분류',['전체']+middle_options,key=key_prefix+'_middle')
    active_only=c.checkbox('사용품목만',value=only_active,key=key_prefix+'_active')
    found=search_items(items,q,only_active=active_only,limit=1000000)
    if major!='전체':found=[r for r in found if r.get('대분류')==major]
    if middle!='전체':found=[r for r in found if r.get('중분류')==middle]
    # Department history is a *priority*, not a permission boundary or a search exclusion.
    _, dep_rows = departments()
    dept_group = next((d.get('그룹명','') for d in dep_rows if d.get('부서명')==department_name),'') if department_name else ''
    def dept_match(r):
        tags={x.strip() for x in safe_str(r.get('부서명','')).split(',') if x.strip()}
        return bool(department_name and item_used_in(r,{department_name},{dept_group} if dept_group else set()))
    if department_name: found.sort(key=lambda r: not dept_match(r))
    st.caption(f'전체 {len(items):,}건 / 표시 {len(found):,}건 · 목록에서 한 행을 선택하세요.'
               + (' · ★ 해당 부서 사용이력 품목 우선' if department_name else ''))
    if not found:
        st.info('검색된 품목이 없습니다.');return None
    columns=['병원품목ID','관리품명','관리규격','관리단위','대분류','중분류']
    df=pd.DataFrame([{**({'부서우선':'★' if dept_match(r) else ''} if department_name else {}),
                      **{k:r.get(k,'') for k in columns}} for r in found])
    df=df.rename(columns={'병원품목ID':'품목ID','관리품명':'품명','관리규격':'규격','관리단위':'단위'})
    # A changing filter must not reuse an unrelated selected row by position.
    fingerprint=hashlib.sha256(('|'.join(r.get('병원품목ID','') for r in found)+q+major+middle+str(active_only)+department_name).encode()).hexdigest()[:12]
    event=st.dataframe(df,hide_index=True,use_container_width=True,height=440,row_height=34,
        on_select='rerun',selection_mode='single-row',key=key_prefix+'_grid_'+fingerprint,
        column_config={'품목ID':st.column_config.TextColumn('품목ID',width='small'),
            '품명':st.column_config.TextColumn('품명',width='large'),
            '규격':st.column_config.TextColumn('규격',width='medium'),
            '단위':st.column_config.TextColumn('단위',width='small')})
    rows=event.selection.rows
    if not rows:
        st.caption(caption)
        return None
    ix=rows[0]
    if ix<0 or ix>=len(found):return None
    selected=found[ix]
    st.caption('선택: '+item_label(selected))
    return selected

def render_inventory(user, preselected=None, selected_department=None):
    deps=department_options(user)
    if not deps:st.warning('배정된 부서가 없습니다.');return
    dept=selected_department if selected_department in deps else st.selectbox('업무부서',list(deps))
    code=deps[dept]
    _,items=catalog()
    selected=preselected or full_catalog_picker(items,'inventory_catalog',department_name=dept)
    if not selected:return
    iid=selected['병원품목ID']
    try:
        unit,base,factor=pack_details(selected,strict=True)
        _,mov=movement_rows(required=True)
    except ValueError as exc:st.error(str(exc));return
    _,stock=load_inventory();_,req=load_requests()
    before=stock_totals(stock,req,mov).get((code,iid),0)
    st.caption('업무부서: '+dept)
    centered_metric(st,'현재 보유량',f'{before:,} {base}')
    mode=st.radio('작업',['사용량 입력','실사·초기재고'],horizontal=True)
    a,b=st.columns([1,3]);qty=int(a.number_input(f'수량 ({base})',min_value=1 if mode=='사용량 입력' else 0,max_value=100000000,step=1))
    memo=b.text_input('비고 (선택)',placeholder='사용 목적 또는 실사 사유')
    after=before-qty if mode=='사용량 입력' else qty
    st.caption(f'저장 후 예상 보유량: {after:,} {base}')
    if st.button('재고 저장',type='primary',disabled=after<0):
        try:
            require_real_session_write()
            principal=workflow_principal(user)
            if not principal or code not in department_options(principal).values():raise PermissionError('부서 권한이 변경됐습니다.')
            _,ii=sheet_data('Hospital_Master');live=next((r for r in ii if r['병원품목ID']==iid),None)
            if not live or pack_details(live,strict=True)!=(unit,base,factor):raise ValueError('품목 단위가 변경됐습니다.')
            h,mm=movement_rows(required=True,fresh=True)
            _,ss=sheet_data('Hospital_Stock');_,rr=sheet_data('Hospital_Request')
            actual=stock_totals(ss,rr,mm).get((code,iid),0)
            if actual!=before:raise ValueError('재고가 변경되었습니다. 다시 조회하세요.')
            if any(r.get('재고단위','').upper()!=base for r in ss+mm if r.get('부서코드')==code and r.get('병원품목ID')==iid):raise ValueError('기존 재고단위를 확인하세요.')
            final=actual-qty if mode=='사용량 입력' else qty
            if final<0:raise ValueError('보유량보다 사용량이 많습니다.')
            append_fields('Hospital_Movement',{'이력ID':uuid.uuid4().hex,'처리일시':now(),'부서코드':code,'병원품목ID':iid,'구분':'사용' if mode=='사용량 입력' else '실사','변동수량':final-actual,'재고단위':base,'처리전재고':actual,'처리후재고':final,'처리자사번':principal['사번'],'비고':delegated_memo(principal,memo,'재고처리')},h)
            dialog_done(f'저장 완료: {final:,} {base}')
        except (ValueError,PermissionError) as exc:st.error(str(exc))


def render_request_new(user, preselected=None, selected_department=None):
    st.subheader('물품 신청')
    deps=department_options(user)
    if not deps:st.warning('신청 가능한 부서가 없습니다.');return
    dept=selected_department if selected_department in deps else st.selectbox('신청 부서',list(deps));code=deps[dept]
    _,items=catalog()
    if preselected is not None:
        selected=next((r for r in items if r.get('병원품목ID')==preselected.get('병원품목ID')),None)
        if selected is not None:st.markdown('**신청 대상 · '+item_label(selected)+'**')
    else:
        selected=None
        st.caption('품목 추가 시 위 통합표에서 행을 선택하세요.')
    if selected:
        qty=st.number_input('신청수량',min_value=1,step=1,value=1)
        try:
            unit,base_unit,pack_factor=pack_details(selected,strict=True)
        except ValueError as exc:
            st.warning(str(exc)+' MASTER에게 포장환산 설정을 요청하세요.')
            return
        st.caption(f'신청단위: {unit} · 자동환산: 1 {unit} = {pack_factor:,} {base_unit} · 신청 {qty:,} {unit} = {int(qty)*pack_factor:,} {base_unit}')
        if st.button('신청 목록에 추가'):
            item={'병원품목ID':selected['병원품목ID'],'관리품명':selected.get('관리품명',''),
                  '관리규격':selected.get('관리규격',''),'신청수량':int(qty),'신청단위':unit,'환산수량':pack_factor,'재고기준단위':base_unit}
            bag=st.session_state.setdefault('cart',[])
            same=next((r for r in bag if r['병원품목ID']==item['병원품목ID'] and r['신청단위']==unit),None)
            if same:same['신청수량']+=int(qty)
            else:bag.append(item)
            st.rerun()
    bag=st.session_state.get('cart',[])
    if bag:
        st.markdown('#### 신청목록')
        st.dataframe(pd.DataFrame(bag),hide_index=True,use_container_width=True)
        remove=st.selectbox('삭제할 품목',['선택 안 함']+list(range(len(bag))),format_func=lambda x: item_label({'병원품목ID':bag[x]['병원품목ID'],'관리품명':bag[x]['관리품명'],'관리규격':bag[x]['관리규격']}) if isinstance(x,int) else x)
        if st.button('선택 품목 제거') and isinstance(remove,int):bag.pop(remove);st.rerun()
        memo=st.text_input('신청 비고')
        confirm=st.checkbox('품목 및 신청단위를 확인했습니다.')
        if st.button('물품 신청 확정',type='primary',disabled=not confirm):
            try:
                require_real_session_write()
                hh,rr=sheet_data('Hospital_Request')
                fresh=workflow_principal(user)
                if not fresh or code not in department_options(fresh).values():raise PermissionError('신청 권한을 확인하세요.')
                _,latest=sheet_data('Hospital_Master');by_id={r['병원품목ID']:r for r in latest}
                payload=[]
                for item in bag:
                    current=by_id.get(item['병원품목ID'])
                    if not current or not active(current.get('사용여부')):raise ValueError('사용중지/삭제 품목이 신청목록에 있습니다.')
                    if not item['신청단위'].strip():raise ValueError('신청단위는 필수입니다.')
                    if '환산수량' not in hh or '재고기준단위' not in hh:
                        raise ValueError('Hospital_Request에 환산수량, 재고기준단위 헤더를 추가해야 합니다.')
                    if (current.get('관리단위','').upper()!=item['신청단위'].upper() or
                        str(pack_details(current,strict=True)[2])!=str(item['환산수량'])):
                        raise ValueError('등록 이후 포장규격이 변경되었습니다. 신청목록을 다시 구성하세요.')
                    payload.append([safe_str({'신청ID':uuid.uuid4().hex,'신청일':now(),'부서코드':code,'신청자사번':user['사번'],
                       '병원품목ID':item['병원품목ID'],'신청수량':item['신청수량'],'신청단위':item['신청단위'],'환산수량':item['환산수량'],'재고기준단위':item['재고기준단위'],
                       '처리상태':'신청','비고':delegated_memo(fresh,memo,'신청')}.get(k,'')) for k in hh])
                ws('Hospital_Request').append_rows(payload,value_input_option='RAW')
                refresh();st.session_state['cart']=[];st.success(f'{len(payload)}건 신청 완료');st.rerun()
            except (ValueError,PermissionError) as exc:st.error(str(exc))


def render_requests(user, filter_item_id=None, department_code=None, task=None, allowed_item_ids=None, *, context="main", compact=False):
    st.subheader('물품 신청·처리 현황')
    _,rows=load_requests()
    _,items=catalog();by_id={r['병원품목ID']:r for r in items}
    _,emps=employees();emp_names={r['사번']:r.get('이름','') for r in emps}
    _,dept_rows=departments();dept_names={r['부서코드']:r['부서명'] for r in dept_rows}
    depts=set(department_options(user).values())
    is_master=user['권한'].upper()=='MASTER' and not st.session_state.get('preview_user')
    visible=[r for r in rows if is_master or r['부서코드'] in depts]
    if allowed_item_ids is not None:
        visible=[r for r in visible if r.get('병원품목ID') in allowed_item_ids]
    if department_code:
        visible=[r for r in visible if r.get('부서코드')==department_code]
    if task=='승인':
        visible=[r for r in visible if r.get('처리상태')=='신청']
    elif task=='수령확인':
        visible=[r for r in visible if r.get('처리상태') in ('승인','출고')]
    if filter_item_id:
        visible=[r for r in visible if r.get('병원품목ID')==filter_item_id]
        st.caption('상단 품목표에서 선택한 품목의 신청내역입니다. 다른 품목은 표에서 선택하세요.')
    visible.sort(key=lambda r:r.get('신청일',''),reverse=True)
    status='전체'
    if task not in ('승인','수령확인'):
        status=st.selectbox('상태 필터',['전체','신청','승인(구매완료)','수령완료','취소완료','반려','출고(구버전)'])
        desired={'승인(구매완료)':'승인','출고(구버전)':'출고','취소완료':REQUEST_CANCEL_STATUS}.get(status,status)
        if desired!='전체':visible=[r for r in visible if r['처리상태']==desired]
    if not visible:
        st.info('처리할 내역이 없습니다.');return
    approval=is_master and task=='승인'
    fingerprint=hashlib.sha256(str((context,user['사번'],is_master,task,department_code,status,[(r['신청ID'],r['처리상태'],r['신청수량'],r.get('출고수량','')) for r in visible])).encode()).hexdigest()[:18]
    select_key='hm_batch_all_'+fingerprint
    epoch_key='hm_batch_epoch_'+fingerprint
    def toggle_all():
        old_key='hm_batch_grid_'+fingerprint+'_'+str(st.session_state.get(epoch_key,0))
        saved=st.session_state.setdefault('hm_batch_qty_'+fingerprint,{})
        for i,changes in st.session_state.get(old_key,{}).get('edited_rows',{}).items():
            if '출고수량' in changes:saved[int(i)]=changes['출고수량']
        st.session_state[epoch_key]=st.session_state.get(epoch_key,0)+1
    bar, summary=st.columns([1,5],vertical_alignment='center')
    all_selected=bar.checkbox('전체선택',key=select_key,on_change=toggle_all)
    summary.caption(f'{len(visible):,}건 · '+('출고수량을 직접 수정할 수 있습니다. 신청단위 기준입니다.' if approval else '실제 출고수량을 확인한 후 수령 처리하세요.'))
    output=[]
    for i,r in enumerate(visible):
        item=by_id.get(r['병원품목ID'],{})
        requested=posint(r['신청수량'])
        shipped=st.session_state.get('hm_batch_qty_'+fingerprint,{}).get(i,requested) if approval else posint(r.get('출고수량') or r['신청수량'])
        output.append({'선택':all_selected,'품명':item.get('관리품명',''),'규격':item.get('관리규격',''),
             '단위':r['신청단위'],'포장':r.get('환산수량') or item.get('관리단위당수량',''),
             '신청수량':requested,'출고수량':shipped,'비고':r.get('비고',''),
             '부서':dept_names.get(r['부서코드'],'부서명 미등록'),'신청자':emp_names.get(r['신청자사번'],'직원명 미등록'),
             '신청일':date_only(r['신청일']),'품목ID':r['병원품목ID'],'HIRA코드':item.get('Hira_코드',''),
             'OCS코드':item.get('OCS_수가코드',''),'구입처':' / '.join(dict.fromkeys(x for x in (item.get('구입처명1',''),item.get('구입처명2','')) if x))})
    df=pd.DataFrame(output)
    editable=['선택','출고수량'] if approval else ['선택']
    edited=st.data_editor(df,hide_index=True,use_container_width=True,height=360 if compact else 620,row_height=32,num_rows='fixed',
        disabled=[c for c in df.columns if c not in editable],
        column_config={**{k:st.column_config.TextColumn(k,width=w) for k,w in {'품명':225,'신청대기':75,'규격':140,'단위':55,'포장':65,'비고':160,'부서':85,'신청자':80,'신청일':100,'품목ID':85,'HIRA코드':105,'OCS코드':100,'구입처':140}.items()},
          '선택':st.column_config.CheckboxColumn('선택',width=55),
          '신청수량':st.column_config.NumberColumn('신청수량',width=85,format='%d'),
          '출고수량':st.column_config.NumberColumn('출고수량',width=85,min_value=1,max_value=100000000,step=1,format='%d',required=True)},
        key='hm_batch_grid_'+fingerprint+'_'+str(st.session_state.get(epoch_key,0)))
    picks=[visible[i] for i,flag in enumerate(edited['선택'].tolist()) if flag]
    shipped_by_id={r['신청ID']:edited.iloc[i]['출고수량'] for i,r in enumerate(visible)}
    if not picks:return
    notes=[r for r in picks if safe_str(r.get('비고'))]
    if notes:
        st.markdown('**선택 품목의 신청 비고**')
        for r in notes:
            st.text(f"{dept_names.get(r['부서코드'],'')} · {by_id.get(r['병원품목ID'],{}).get('관리품명','')} : {r['비고']}")
    if is_master and all(r['처리상태']=='신청' for r in picks):
        approve=[r for r in picks if r['처리상태']=='신청']
        if len(approve)!=len(picks):
            st.warning('승인은 신청 상태의 품목만 선택하세요.');return
        st.caption(f'{len(approve)}건 선택 · MASTER 승인 = 구매 완료')
        if st.button(f'{len(approve)}건 일괄 승인(구매완료)',type='primary'):
            try:
                with request_write_lock():
                    require_real_session_write();must_master()
                    hh,live=sheet_data('Hospital_Request')
                    by_request={r['신청ID']:r for r in live}
                    if any(r['신청ID'] not in by_request or by_request[r['신청ID']]['처리상태']!='신청' for r in approve):
                        raise ValueError('선택한 신청의 상태가 변경되었습니다. 동기화 후 다시 진행하세요.')
                    update_fields=['처리상태','승인자','승인일','출고수량','출고일']
                    require_columns(hh,update_fields,'Hospital_Request')
                    stamp=now();ops=[]
                    for r in approve:
                        latest=by_request[r['신청ID']]
                        values={'처리상태':'승인','승인자':st.session_state.employee_id,
                                '승인일':stamp,'출고수량':posint(shipped_by_id[r['신청ID']]),'출고일':stamp}
                        if latest['신청수량']!=r['신청수량']:raise ValueError('신청수량이 변경되었습니다. 다시 확인하세요.')
                        if values['출고수량']*posint(latest.get('환산수량') or '1')>100000000:raise ValueError('출고 환산수량 범위를 확인하세요.')
                        for field,value in values.items():
                            ops.append({'range':f'{colref(hh.index(field)+1)}{latest["_row"]}',
                                        'values':[[safe_str(value)]]})
                    ws('Hospital_Request').batch_update(ops,value_input_option='RAW')
                    dialog_done(f'{len(approve)}건 승인 완료')
            except (ValueError,PermissionError) as exc:
                st.error(f'처리 중단: {exc} · 상태를 다시 확인하세요.')
    elif all(r['처리상태'] in ('승인','출고') for r in picks):
        if any(r['부서코드'] not in depts and not is_master for r in picks):
            st.error('본인 담당 부서의 신청만 수령확인할 수 있습니다.');return
        st.caption(f'{len(picks)}건 선택 · 수령완료 처리 시 재고 자동 증가 (중복 합산 없음)')
        receipt_check=st.checkbox('선택 품목의 실제 수령·수량을 확인했습니다.', key='receipt_batch_confirm_'+fingerprint)
        if st.button(f'{len(picks)}건 일괄 수령확인',type='primary',disabled=not receipt_check):
            try:
                with request_write_lock():
                    require_real_session_write()
                    principal=workflow_principal(user)
                    if not principal:raise PermissionError('로그인 권한이 변경되었습니다.')
                    permitted=set(department_options(principal).values())
                    hh,live=sheet_data('Hospital_Request')
                    require_columns(hh,['처리상태','출고수량','환산수량','재고기준단위','수령일','수령자'],'Hospital_Request')
                    ids=[r['신청ID'] for r in picks]
                    if len(ids)!=len(set(ids)):raise ValueError('중복 신청ID가 선택되었습니다.')
                    by_request={r['신청ID']:r for r in live}
                    if len(by_request)!=len(live):raise ValueError('기존 신청ID 중복으로 처리를 중단했습니다.')
                    _,latest_items=sheet_data('Hospital_Master')
                    items_by_id={r['병원품목ID']:r for r in latest_items}
                    _,live_stock=sheet_data('Hospital_Stock')
                    _,live_mov=movement_rows(required=True,fresh=True)
                    stock_by_key={(r['부서코드'],r['병원품목ID']):r for r in live_stock}
                    ops=[];stamp=now()
                    for rid in ids:
                        rec=by_request.get(rid)
                        if not rec or rec['처리상태'] not in ('승인','출고'):
                            raise ValueError('신청 상태가 변경됐습니다. 새로고침 후 재시도하세요.')
                        if principal['권한'].upper()!='MASTER' and rec['부서코드'] not in permitted:
                            raise PermissionError('수령 가능 부서가 아닙니다.')
                        qty=posint(rec.get('출고수량') or rec.get('신청수량'))
                        factor=posint(rec.get('환산수량') or '1')
                        item=items_by_id.get(rec['병원품목ID'])
                        if not item:raise ValueError('품목 마스터에 없는 신청이 있습니다.')
                        base=pack_details(item)[1]
                        recorded_base=safe_str(rec.get('재고기준단위')) or base
                        if recorded_base.upper()!=base.upper():
                            raise ValueError('신청 당시의 재고기준단위와 현재 기준이 다릅니다. MASTER 확인이 필요합니다.')
                        stock_row=stock_by_key.get((rec['부서코드'],rec['병원품목ID']))
                        if any(r.get('재고단위','').upper()!=base.upper() for r in live_mov if r['부서코드']==rec['부서코드'] and r['병원품목ID']==rec['병원품목ID']):raise ValueError('사용 이력의 재고단위가 다릅니다.')
                        if stock_row and safe_str(stock_row.get('재고단위')).upper()!=base.upper():
                            raise ValueError('재고 시트의 단위가 다른 신청이 포함돼 있습니다.')
                        if qty*factor>100000000:raise ValueError('환산수량이 지나치게 큽니다.')
                        ops.append({'range':f'{colref(hh.index("처리상태")+1)}{rec["_row"]}', 'values':[['수령완료']]})
                        if '수령일' in hh:ops.append({'range':f'{colref(hh.index("수령일")+1)}{rec["_row"]}', 'values':[[stamp]]})
                        if '수령자' in hh:ops.append({'range':f'{colref(hh.index("수령자")+1)}{rec["_row"]}', 'values':[[principal['사번']]]})
                        if principal['사번']!=st.session_state.get('employee_id'):
                            ops.append({'range':f'{colref(hh.index("비고")+1)}{rec["_row"]}', 'values':[[delegated_memo(principal,rec.get('비고',''),'수령')]]})
                    # Google Sheets batch: requests change state once; inventory totals derive from that state.
                    ws('Hospital_Request').batch_update(ops,value_input_option='RAW')
                    dialog_done(f'{len(ids)}건 수령완료 · 재고 자동반영')
            except (ValueError,PermissionError) as exc:st.error(f'수령 중단: {exc}')
    else:
        st.warning('서로 다른 처리상태를 함께 선택했습니다. 신청 또는 수령확인 건만 묶어 주세요.')


# 심평원 공식 REST OpenAPI: Google Drive 원본파일은 필요하지 않습니다.
HIRA_API_URL = 'https://apis.data.go.kr/B551182/mcatInfoService1.2/getPaymentNonPaymentList1.2'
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

def hira_value(raw, names):
    for name in names:
        value=safe_str(raw.get(name,''))
        if value:return value
    return ''

def hira_normalized_date(value):
    value=safe_str(value)
    return f'{value[:4]}-{value[4:6]}-{value[6:]}' if re.fullmatch(r'\d{8}',value) else value

@st.cache_data(ttl=600, show_spinner=False)
def official_search(query: str, search_by: str = '품명', page: int = 1):
    """Search one official API page per click; never download the whole catalog."""
    query=safe_str(query).strip()
    if len(query)<2: raise ValueError('검색어는 최소 2글자 이상 입력해 주세요.')
    params_by={'품명':'itmNm','심평원 코드':'mcatCd','수입(판매)업소':'impEntpNm'}
    if search_by not in params_by: raise ValueError('지원하지 않는 검색 조건입니다.')
    if search_by=='심평원 코드' and not re.fullmatch(r'[A-Za-z0-9-]{4,30}',query):
        raise ValueError('심평원 코드 형식을 확인해 주세요.')
    if not 1<=int(page)<=100: raise ValueError('검색 페이지는 1~100 사이로 입력하세요.')
    key=safe_str(st.secrets['hira_api']['service_key'])
    if not key: raise ValueError('Streamlit Secrets의 심평원 API 키를 확인하세요.')
    try:
        response=requests.get(HIRA_API_URL,params={'ServiceKey':unquote(key),params_by[search_by]:query,
            'pageNo':int(page),'numOfRows':30},timeout=(8,20))
        response.raise_for_status()
        root=ET.fromstring(response.content)
    except requests.RequestException as exc:
        raise RuntimeError('심평원 API 통신 오류입니다. 잠시 후 다시 검색해 주세요.') from exc
    except ET.ParseError as exc:
        raise RuntimeError('심평원 API에서 XML이 아닌 응답이 왔습니다. 인증키 및 API 상태를 확인하세요.') from exc
    error=safe_str(root.findtext('.//resultCode'))
    if error and error not in ('00','0','NORMAL_SERVICE','INFO-000'):
        msg=safe_str(root.findtext('.//resultMsg'))[:90]
        raise RuntimeError(f'심평원 공식 API 오류 {error}'+(f' ({msg})' if msg else '')+
                           '. 인증키·검색조건·서비스 상태를 확인해 주세요.')
    found=[{node.tag.split('}')[-1]:safe_str(node.text) for node in item}
           for item in root.findall('.//item')]
    count=root.findtext('.//totalCount')
    total=int(count) if count and count.isdigit() else None
    if search_by=='심평원 코드':
        found=[r for r in found if safe_str(r.get('mcatCd')).upper()==query.upper()]
    # The source may repeat the same record in a single response.
    unique={}
    for record in found:
        k=tuple(record.get(c,'') for c in ('mcatCd','itmNm','nomNm','mnfEntpNm','impEntpNm','adtStaDd','adtEndDd','mxUnprc'))
        unique[k]=record
    return list(unique.values()),total, bool(total is not None and page*30<total)


@st.cache_data(ttl=3600, show_spinner=False)
def local_hira_catalog():
    """One small local index; NEVER treat its 2026-11 snapshot as current official pricing."""
    filepath=BASE_DIR/'material'/'hira_catalog_index.csv'
    if not filepath.is_file():
        raise ValueError('hira_catalog_index.csv가 없습니다. GitHub 루트에 색인 파일을 올려주세요.')
    frame=pd.read_csv(filepath,dtype=str,keep_default_na=False,encoding='utf-8-sig')
    needed={'mcatCd','itmNm','nomNm','mnfEntpNm','impEntpNm','mxUnprc','adtStaDd','adtEndDd'}
    if not needed.issubset(frame.columns):raise ValueError('공식 검색 색인의 컬럼 구조를 확인해 주세요.')
    frame['_search_name']=frame['itmNm'].str.casefold()
    frame['_search_maker']=(frame['mnfEntpNm']+' '+frame['impEntpNm']).str.casefold()
    return frame

def local_hira_search(query: str, mode: str='품명', page: int=1):
    """Local substring search, zero remote requests; each result keeps its original specification."""
    q=safe_str(query).casefold()
    if len(q)<2:raise ValueError('검색어는 2글자 이상 입력해 주세요.')
    if mode not in ('품명','수입(판매)업소'):raise ValueError('지원하지 않는 검색 방식입니다.')
    df=local_hira_catalog()
    search_col='_search_name' if mode=='품명' else '_search_maker'
    tokens=q.split()
    mask=pd.Series(True,index=df.index)
    for token in tokens:
        mask &= df[search_col].str.contains(re.escape(token),regex=True,na=False)
    found=df.loc[mask]
    # Keep all different specifications; drop only identical source repeats.
    found=found.drop_duplicates(['mcatCd','itmNm','nomNm','mnfEntpNm','impEntpNm','adtStaDd','adtEndDd','mxUnprc'])
    count=len(found)
    start=(int(page)-1)*30
    recs=found.iloc[start:start+30].drop(columns=['_search_name','_search_maker']).to_dict('records')
    return recs,count,start+30<count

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


def official_lookup(code: str):
    """Full-code history for safe price comparison, independent of paged name search."""
    key=safe_str(st.secrets['hira_api']['service_key'])
    return hira_fetch_code(code,key)


def hira_result_frame(records):
    fields={'mcatCd':'심평원 코드','itmNm':'공식 품명','nomNm':'규격','unit':'단위',
        'mnfEntpNm':'제조회사','impEntpNm':'수입(판매)업소','mxUnprc':'상한금액',
        'adtStaDd':'적용일자','adtEndDd':'종료일자','payTpNm':'급여구분'}
    return pd.DataFrame([{name:r.get(key,'') for key,name in fields.items()} for r in records])

def hira_official_fields(raw):
    return {key: (hira_normalized_date(hira_value(raw,names)) if '일자' in key else hira_value(raw,names))
        for key,names in HIRA_API_TO_LOCAL.items()}

def chosen_hira_record(raws,item=None):
    if len(raws)==1:return raws[0]
    if not raws:return None
    # 복수 응답은 임의로 대표품목을 선택하지 않음.
    return None

HIRA_FIELD_MAP={
 'Hira_품명':'품명','Hira_규격':'규격','Hira_단위':'단위','Hira_상한금액':'상한금액',
 'Hira_최초등재일':'최초등재일','Hira_적용일자':'적용일자','Hira_종료일자':'종료일자',
 'Hira_중분류':'중분류','Hira_중분류코드':'중분류코드','Hira_제조회사':'제조회사',
 'Hira_재질':'재질','Hira_고시번호':'고시번호','Hira_중복인정여부':'중복인정여부',
 'Hira_비고':'비고','Hira_본인부담50':'본인부담률 50/100',
 'Hira_본인부담80':'본인부담률80/100','Hira_본인부담90':'본인부담률90/100',
 'Hira_제조수입업소':'제조·수입업소','Hira_구분':'_급여구분',
}

def norm_price(value):
    return re.sub(r'[\s,₩원]','',safe_str(value))

def render_hira_changes():
    must_master()
    st.subheader('심평원 상한가 변경관리')
    st.info('자동점검은 심평원 공식 상한가와 병원 등록 상한가를 비교합니다. 확인 후 승인하면 Hospital_Master의 Hira_상한금액만 변경되며 OCS 자체는 수정되지 않습니다.')
    st.caption('병원 보유품목을 품명으로 찾거나 전체 점검합니다. 코드 입력은 필요 없습니다. 변경 승인 전까지 DB 원본은 그대로 유지됩니다.')
    _,items=catalog()
    mode=st.radio('검토 범위',['병원 품목 검색·선택','전체 보유품목 순차점검'],horizontal=True,key='hira_change_mode')
    related_items=[]
    if mode=='병원 품목 검색·선택':
        keyword=st.text_input('병원 품명·규격·업체명 검색',key='hira_change_name',placeholder='예: 손목 보호대 / 카테터')
        matches=search_items(items,keyword,limit=250) if keyword.strip() else []
        if keyword.strip():
            st.caption(f'검색된 병원 품목 {len(matches)}건 (최대 250건)')
            chosen_item=selection_table(matches,'hira_change_item_'+hashlib.md5(keyword.encode()).hexdigest()[:12]) if matches else None
            if chosen_item:related_items=[chosen_item]
    else:
        lookup_codes=sorted({safe_str(r.get('Hira_코드') or r.get('OCS_표준코드')).upper()
            for r in items if safe_str(r.get('Hira_코드') or r.get('OCS_표준코드'))})
        lookup_codes=[code for code in lookup_codes if re.fullmatch(r'[A-Z0-9-]{4,30}',code)]
        st.caption(f'병원 보유 품목 고유코드 {len(lookup_codes):,}개 · 1회 30코드씩 점검 (API 호출량 보호)')
        offset=st.number_input('점검 시작 위치',min_value=0,max_value=max(0,len(lookup_codes)-1),step=30,value=0)
    if st.button('심평원 공식정보 조회·비교',type='primary',disabled=mode=='병원 품목 검색·선택' and not related_items):
        try:
            must_master()
            if mode=='병원 품목 검색·선택':
                chosen_item=related_items[0]
                code=safe_str(chosen_item.get('Hira_코드') or chosen_item.get('OCS_표준코드')).upper()
                codes=[code] if re.fullmatch(r'[A-Z0-9-]{4,30}',code) else []
                if not codes:raise ValueError('선택된 병원 품목에 공식 조회 가능한 코드가 없습니다. 신규 품목 검색 메뉴에서 먼저 공식 코드를 연결해 주세요.')
                selected_id=chosen_item['병원품목ID']
            else:
                codes=lookup_codes[int(offset):int(offset)+30]
                selected_id=None
            change=[];conflicts=[];fail=[]
            with st.spinner('심평원 공식 API 확인 중...'):
                for code in codes:
                    try:found=official_lookup(code)
                    except Exception as e:
                        fail.append({'코드':code,'사유':str(e)[:140]});continue
                    related=[r for r in items if safe_str(r.get('Hira_코드') or r.get('OCS_표준코드')).upper()==code
                             and (selected_id is None or r['병원품목ID']==selected_id)]
                    h,_=catalog()
                    for item in related:
                        matched,reason=hira_resolve_record(found,item,datetime.now(KST).date())
                        if matched is None:
                            conflicts.append({'코드':code,'공식결과수':len(found),'대상품목':item['병원품목ID'],'검토':reason,'구분':'확인필요'})
                            continue
                        official=hira_official_fields(matched)
                        # The routine change check focuses on confirmed price changes.
                        # Other fields can be manually reviewed without generating mass false alarms.
                        status,rate,reason=hira_assess_price(item,matched)
                        if status in ('review','unpriced'):
                            conflicts.append({'코드':code,'공식결과수':len(found),'대상품목':item['병원품목ID'],'검토':reason,'구분':'확인필요' if status=='review' else '참고'})
                        if not rate or 'Hira_상한금액' not in h:
                            continue
                        change.append({'병원품목ID':item['병원품목ID'],'Hira_코드':code,
                            **rate,'출처':'심평원 공식 OpenAPI'})
            st.session_state['hira_preview']=(change,conflicts)
            st.session_state['hira_failed']=fail
            st.session_state['hira_checked']=len(codes)
        except Exception as exc:
            LOGGER.exception('HIRA API scan failed')
            st.error(f'심평원 조회 실패: {str(exc)[:200]}')
    if 'hira_preview' in st.session_state:
        changes,conflicts=st.session_state['hira_preview']
        reviews=[r for r in conflicts if r.get('구분')!='참고']
        references=[r for r in conflicts if r.get('구분')=='참고']
        st.write(f"이번 조회 {st.session_state.get('hira_checked',0)}코드 · 상한가 변경 후보 {len(changes)}건 · 확인 필요 {len(reviews)}건")
        if reviews:st.dataframe(pd.DataFrame(reviews),hide_index=True,use_container_width=True)
        if references:
            with st.expander(f'참고 기록 {len(references)}건 (확인 필요 제외)'):
                st.dataframe(pd.DataFrame(references),hide_index=True,use_container_width=True)
        failed=st.session_state.get('hira_failed',[])
        if failed:st.warning(f'API 오류 {len(failed)}코드. 재시도 전 내용을 확인하세요.');st.dataframe(pd.DataFrame(failed),hide_index=True)
        if changes:
            st.dataframe(pd.DataFrame(changes),hide_index=True,use_container_width=True)
            if st.button('변경 후보를 승인 대기 목록에 저장'):
                try:
                    must_master()
                    ch,previous=sheet_data('HIRA_Change');require_columns(ch,CHANGE_REQUIRED,'HIRA_Change')
                    keys={(r['병원품목ID'],normalize_hira_change_field(r['변경항목']),r['신규값']) for r in previous if r.get('상태')=='대기'}
                    rows=[]
                    for c in changes:
                        field=normalize_hira_change_field(c['변경항목'])
                        key=(c['병원품목ID'],field,c['신규값'])
                        if key in keys:continue
                        keys.add(key)
                        rec={'변경ID':uuid.uuid4().hex,'발견일시':now(),**c,'변경항목':field,'상태':'대기'}
                        rows.append([rec.get(column,'') for column in ch])
                    if rows:ws('HIRA_Change').append_rows(rows,value_input_option='RAW')
                    refresh();st.session_state.pop('hira_preview',None)
                    st.success(f'승인 대기 {len(rows)}건 저장');st.rerun()
                except (ValueError,PermissionError) as exc:st.error(str(exc))
    st.divider();st.markdown('#### 변경 승인')
    ch,pending=load('HIRA_Change')
    require_columns(ch,CHANGE_REQUIRED,'HIRA_Change')
    pending=[r for r in pending if r.get('상태')=='대기']
    if not pending:st.info('승인 대기 중인 변경이 없습니다.');return
    choices={r['변경ID']:f"{r['병원품목ID']} / {normalize_hira_change_field(r['변경항목'])} : {r['기존값']} → {r['신규값']}" for r in pending}
    mid=st.selectbox('승인 대상',list(choices),format_func=lambda x:choices[x])
    target=next(r for r in pending if r['변경ID']==mid)
    st.write(f"**적용일자:** {target['적용일자']}　**고시:** {target['고시번호']}")
    approved=st.checkbox('실제 해당 품목·규격·적용일자를 확인했습니다.')
    a,b=st.columns(2)
    decision='승인' if a.button('변경 승인 및 반영',type='primary',disabled=not approved) else ('반려' if b.button('변경 반려') else '')
    if decision:
        try:
            must_master()
            ch,latest=sheet_data('HIRA_Change')
            row=next((r for r in latest if r['변경ID']==mid),None)
            if not row or row['상태']!='대기':raise ValueError('이미 처리된 변경입니다.')
            if decision=='승인':
                mh,master=sheet_data('Hospital_Master')
                item=next((r for r in master if r['병원품목ID']==row['병원품목ID']),None)
                field=normalize_hira_change_field(row['변경항목'])
                if not item or field not in mh:raise ValueError('변경 대상 또는 컬럼이 없습니다.')
                if safe_str(item[field])!=row['기존값']:raise ValueError('기존 값이 바뀌었습니다. 다시 비교하세요.')
                if field!=HIRA_PRICE_FIELD:raise ValueError('자동 승인 허용 항목이 아닙니다.')
                set_fields('Hospital_Master',item,{field:row['신규값'],**({'수정일':now(),'수정자':st.session_state.employee_id} if all(x in mh for x in ('수정일','수정자')) else {})},mh)
            ch,new_rows=sheet_data('HIRA_Change')
            row=next(r for r in new_rows if r['변경ID']==mid)
            set_fields('HIRA_Change',row,{'상태':decision,'승인자':st.session_state.employee_id,'승인일시':now(),'반영일시':now() if decision=='승인' else ''},ch)
            st.success(f'{decision} 완료');st.rerun()
        except (ValueError,PermissionError) as exc:st.error(str(exc))
    st.caption('정기 자동점검은 GitHub Actions에서 실행됩니다. 위 조회·비교 버튼은 MASTER 수동 점검용입니다.')

def initialize_master_if_needed(users,headers):
    masters=[r for r in users if r.get('권한','').upper()=='MASTER' and active(r.get('사용여부'))]
    if not masters:st.error('Emp에 사용중인 MASTER가 없습니다.');st.stop()
    if any(r.get('PIN해시') and r.get('PIN솔트') for r in masters):return
    render_header('최초 관리자 설정')
    st.info('최초 MASTER PIN을 등록해 주세요. 기존 Auth 시트를 사용하지 않습니다.')
    with st.form('setup_master'):
        eid=st.text_input('MASTER 사번',max_chars=6)
        setup=st.text_input('관리자 설정키',type='password')
        pin=st.text_input('새 PIN',type='password')
        confirm=st.text_input('PIN 확인',type='password')
        go=st.form_submit_button('최초 PIN 등록',type='primary')
    if go:
        try:
            user=next((r for r in masters if r['사번']==eid),None)
            if not user or not hmac.compare_digest(setup,safe_str(st.secrets['treatments'].get('admin_setup_key',''))):
                raise ValueError('인증정보가 틀립니다.')
            if pin!=confirm:raise ValueError('새 PIN이 일치하지 않습니다.')
            digest,salt=make_pin(pin)
            set_fields('Emp',user,{'PIN해시':digest,'PIN솔트':salt,'변경필요':'N','최종수정일':now()},headers)
            st.success('MASTER PIN을 등록했습니다. 로그인해 주세요.');st.rerun()
        except ValueError as exc:st.error(str(exc))
    st.stop()


def visible_request_history(user, item_id=None, department_code=None):
    """Read-only history, limited to authorized departments."""
    allowed=set(department_options(user).values())
    master=(user.get('권한','').upper()=='MASTER' and not st.session_state.get('preview_user')
            and not st.session_state.get('hm_user_mode'))
    _, rows=load_requests()
    rows=[r for r in rows if (master or r.get('부서코드') in allowed)
          and (item_id is None or r.get('병원품목ID')==item_id)
          and (department_code is None or r.get('부서코드')==department_code)]
    return sorted(rows,key=lambda r:(r.get('처리상태')=='신청',r.get('신청일','')),reverse=True)


def request_history_records(rows):
    _,items=catalog();lookup={r['병원품목ID']:r for r in items}
    _,dd=departments();deps={r['부서코드']:r['부서명'] for r in dd}
    _,ee=employees();names={r['사번']:r['이름'] for r in ee}
    canceled=any(r.get('처리상태')==REQUEST_CANCEL_STATUS for r in rows)
    delegated=any(safe_str(r.get('대리취소대상사번')) for r in rows)
    data=[]
    for r in rows:
        item=lookup.get(r.get('병원품목ID'),{})
        record={'신청일':r.get('신청일','').replace('T',' ')[:16],
                     '부서':deps.get(r.get('부서코드'),r.get('부서코드','')),
                     '신청자':names.get(r.get('신청자사번'),r.get('신청자사번','')),
                     '품명':item.get('관리품명') or r.get('병원품목ID',''),'규격':item.get('관리규격',''),
                     '신청수량':r.get('신청수량',''),'단위':r.get('신청단위',''),'비고':r.get('비고',''),
                     '출고수량':r.get('출고수량',''),
                     '상태':{'신청':'신청대기','승인':'수령대기','출고':'수령대기',REQUEST_CANCEL_STATUS:'취소완료'}.get(r.get('처리상태'),r.get('처리상태',''))}
        if canceled:
            actor=safe_str(r.get('취소자사번'))
            record.update({'취소자':f'{names[actor]} ({actor})' if actor in names else actor,
                           '취소일시':safe_str(r.get('취소일시')).replace('T',' ')[:19],
                           '취소사유':r.get('취소사유','')})
        if delegated:
            target=safe_str(r.get('대리취소대상사번'))
            record['대리업무 대상']=f'{names[target]} ({target})' if target in names else target
        data.append(record)
    return data


def request_history_table(rows, *, height=250):
    if not rows:
        st.caption('신청 내역이 없습니다.');return
    st.dataframe(pd.DataFrame(request_history_records(rows)),hide_index=True,use_container_width=True,height=height)


def render_request_cancellations(user, rows, *, context='history'):
    """Select complete pending request rows within the current department filter."""
    permitted=request_cancel_departments(user)
    candidates=[r for r in rows if request_cancel_allowed(r,user,departments_map=permitted)]
    scope='현재 조회 중인 모든 부서' if user.get('권한','').upper()=='MASTER' else '현재 담당부서의 본인 신청'
    st.caption(f'{scope} 중 승인 전 신청만 취소할 수 있습니다. 구매·수령이 진행된 건은 제외됩니다.')
    if not candidates:
        st.info('현재 조회 조건에서 취소할 수 있는 신청대기 건이 없습니다.');return
    signature=(context,st.session_state.get('employee_id'),user.get('사번'),
               st.session_state.get('hm_user_mode'),st.session_state.get('hm_acting_dept'),
               [(r.get('신청ID'),*[safe_str(r.get(k)) for k in REQUEST_CANCEL_SNAPSHOT_FIELDS]) for r in candidates])
    fingerprint=hashlib.sha256(str(signature).encode()).hexdigest()[:20]
    prefix='hm_cancel_'+fingerprint
    epoch_key=prefix+'_epoch'
    def toggle_all():
        st.session_state[epoch_key]=st.session_state.get(epoch_key,0)+1
    all_selected=st.checkbox(f'취소 가능한 {len(candidates):,}건 전체선택',key=prefix+'_all',on_change=toggle_all)
    records=request_history_records(candidates)
    output=[{'선택':all_selected,**{k:row[k] for k in ('품명','규격','신청수량','단위','부서','신청자','신청일','비고')}} for row in records]
    frame=pd.DataFrame(output)
    edited=st.data_editor(frame,hide_index=True,use_container_width=True,height=320,row_height=32,num_rows='fixed',
        disabled=[c for c in frame.columns if c!='선택'],
        column_config={'선택':st.column_config.CheckboxColumn('선택',width=50),
                       **{k:st.column_config.TextColumn(k,width=w) for k,w in
                          {'품명':260,'규격':110,'신청수량':75,'단위':50,'부서':90,'신청자':80,'신청일':140,'비고':160}.items()}},
        key=prefix+'_grid_'+str(st.session_state.get(epoch_key,0)))
    picks=[r for r,chosen in zip(candidates,edited['선택'].tolist()) if chosen]
    if not picks:
        st.caption('취소할 신청을 선택하세요. 각 품목의 신청수량 전체가 취소됩니다.');return
    st.markdown(f'**선택한 {len(picks):,}건을 취소합니다.**')
    reason_kind=st.selectbox('취소 사유',['중복 신청','수량 착오','품목 선택 착오','사용 계획 변경','기타'],
                           index=None,placeholder='취소 사유 선택',key=prefix+'_reason')
    detail=st.text_input('상세 사유 (기타 선택 시 필수)',max_chars=250,key=prefix+'_detail')
    reason=('기타: '+detail.strip() if reason_kind=='기타' else
            (reason_kind or '')+(' · '+detail.strip() if detail.strip() else ''))
    valid_reason=bool(reason_kind and (reason_kind!='기타' or detail.strip()))
    confirmation=hashlib.sha256(str(([r['신청ID'] for r in picks],reason)).encode()).hexdigest()[:16]
    confirmed=st.checkbox('선택한 품목과 신청수량을 확인했습니다.',key=prefix+'_confirm_'+confirmation)
    st.caption('취소 후에는 신청대기 목록에서 제외되며, 전체 이력에 취소자·일시·사유가 남습니다.')
    if st.button(f'선택한 {len(picks):,}건 신청취소',type='primary',disabled=not (confirmed and valid_reason),key=prefix+'_save'):
        try:
            count=cancel_pending_requests(user,picks,reason)
        except (ValueError,PermissionError) as exc:
            refresh();st.error(f'취소 중단: {exc}')
        except Exception:
            refresh();LOGGER.exception('Request cancellation result could not be confirmed')
            st.error('취소 결과를 확인하지 못했습니다. 신청내역을 새로고침하여 상태를 확인해 주세요.')
        else:
            dialog_done(f'{count:,}건 신청취소 완료 · 전체 이력에서 확인할 수 있습니다.')


@st.dialog('신청·처리 관리',width='large')
def request_history_popup(user, current_dept=None):
    master=(user.get('권한','').upper()=='MASTER' and not st.session_state.get('preview_user')
            and not st.session_state.get('hm_user_mode'))
    deps=department_options(user)
    if not deps and not master:st.warning('담당부서가 없습니다.');return
    options=['전체']+list(deps) if len(deps)>1 or master else list(deps)
    a,b=st.columns([1,3],vertical_alignment='bottom')
    dept=a.selectbox('업무부서',options,index=options.index(current_dept) if current_dept in options else 0,key='hm_history_dept_'+user['사번'])
    modes=['신청내역','신규 신청','승인하기','수령확인','전체 이력'] if master else ['신청내역','신규 신청','수령확인','전체 이력']
    mode=b.radio('업무 선택',modes,horizontal=True,key='hm_history_mode_'+user['사번'])
    code=deps.get(dept)
    rows=visible_request_history(user,department_code=code)
    x,y=st.columns(2)
    centered_metric(x,'신청대기',f"{sum(r.get('처리상태')=='신청' for r in rows):,}")
    centered_metric(y,'수령대기',f"{sum(r.get('처리상태') in ('승인','출고') for r in rows):,}")
    if mode=='신규 신청':
        if not code:st.info('신청할 부서를 선택하세요.');return
        _,items=catalog()
        q=st.text_input('품목검색',placeholder='품명 · 규격 · 코드 · 구입처',key='hm_history_new_query')
        found=search_items(items,q,only_active=True,limit=100000)
        if not found:st.info('검색된 품목이 없습니다.');return
        lookup={r['병원품목ID']:r for r in found}
        iid=st.selectbox('신청 품목',list(lookup),format_func=lambda k:item_label(lookup[k]),index=None,placeholder='품목 선택',key='hm_history_new_item')
        if iid:render_request_popup_body(user,lookup[iid],dept,context='history')
    elif mode in ('승인하기','수령확인'):
        render_requests(user,department_code=code,task='승인' if mode=='승인하기' else '수령확인',context='history',compact=True)
    else:
        if mode=='신청내역':
            rows=[r for r in rows if r.get('처리상태') in ('신청','승인','출고')]
            cancel_mode=st.toggle('취소할 신청 선택',value=False,
                                  key='hm_history_cancel_'+user['사번'],disabled=bool(st.session_state.get('preview_user')))
            if cancel_mode:
                render_request_cancellations(user,rows,context='history_'+safe_str(code))
            else:
                st.caption(f'{len(rows):,}건 · 비고 및 출고수량 확인')
                request_history_table(rows,height=360)
        else:
            filters={'전체':None,'신청대기':('신청',),'수령대기':('승인','출고'),
                     '수령완료':('수령완료',),'취소완료':(REQUEST_CANCEL_STATUS,),'반려':('반려',)}
            choice=st.selectbox('이력 상태',list(filters),key='hm_history_status_'+user['사번'])
            if filters[choice] is not None:rows=[r for r in rows if r.get('처리상태') in filters[choice]]
            st.caption(f'{len(rows):,}건 · 취소된 신청도 원래 신청내용과 함께 보관됩니다.')
            request_history_table(rows,height=360)


def render_workspace_header(user):
    """Compact summary in the same row as the title; no separate dashboard panel."""
    _, items = catalog()
    _, requests = load_requests()
    _, stock = load_inventory()
    allowed = set(department_options(user).values())
    is_master = user.get('권한','').upper() == 'MASTER' and not st.session_state.get('preview_user')
    req = [r for r in requests if is_master or r.get('부서코드') in allowed]
    holdings = [r for r in stock if is_master or r.get('부서코드') in allowed]
    heading, a, b, c, d = st.columns([4.3,1.2,1.2,1.2,1.25], vertical_alignment='center',gap='small')
    with heading:
        st.markdown('### HISMEDI 물품관리')
        st.caption('병원 통합품목 · 신청/처리 · 재고')
    centered_metric(a, '전체 품목',f'{len(items):,}')
    centered_metric(b, '신청 대기',f"{sum(r.get('처리상태')=='신청' for r in req):,}")
    centered_metric(c, '수령 대기',f"{sum(r.get('처리상태') in ('승인','출고') for r in req):,}")
    balances=stock_totals(holdings,req,[r for r in movement_rows()[1] if is_master or r.get("부서코드") in allowed])
    centered_metric(d, '재고 품목',f'{sum(v!=0 for v in balances.values()):,}')
    if is_master:
        _,changes=load('HIRA_Change')
        pending=sum(r.get('상태')=='대기' for r in changes)
        if pending:
            st.info(f'심평원 변경 승인대기 {pending}건 · 왼쪽 메뉴 → 상한가 변경관리에서 처리')


def unified_item_table(items, user, department_name):
    """Single shared selection grid for lookup, ordering, inventory and editing."""
    q=st.text_input('통합 품목 검색',placeholder='품명 · 규격 · 업체명 · 수가코드 · 심평원 코드',key='one_catalog_search')
    a,b,c=st.columns([1.4,1.5,1.1],gap='medium')
    major_options=sorted({r.get('대분류','') for r in items if r.get('대분류')})
    major=a.selectbox('대분류',['전체']+major_options,key='one_catalog_major')
    mids=sorted({r.get('중분류','') for r in items if r.get('중분류') and (major=='전체' or r.get('대분류')==major)})
    middle=b.selectbox('중분류',['전체']+mids,key='one_catalog_middle')
    only_active=c.checkbox('사용품목만',value=True,key='one_catalog_active')
    pool=search_items(items,q,only_active=only_active,limit=100000)
    if major!='전체':pool=[r for r in pool if r.get('대분류')==major]
    if middle!='전체':pool=[r for r in pool if r.get('중분류')==middle]
    # Visible scope is informational; no operation permissions are inferred from tags.
    _,dlist=departments()
    group=next((r['그룹명'] for r in dlist if r['부서명']==department_name),'')
    scope=st.radio('품목 표시 범위',['담당부서 사용품목','전체 품목'],horizontal=True,key='one_catalog_scope') if department_name else '전체 품목'
    if department_name and scope!='전체 품목':
        def used(row):
            tokens={x.strip() for x in safe_str(row.get('부서명','')).split(',') if x.strip()}
            return item_used_in(row,{department_name},{group} if group else set())
        pool=[r for r in pool if used(r)]
    st.caption(f'검색 결과 {len(pool):,} / 전체 {len(items):,}품목 · 품목 행을 클릭하면 아래에서 업무를 선택할 수 있습니다.')
    if not pool:
        st.info('해당 조건의 품목이 없습니다. 「전체 품목」으로 전환하거나 검색조건을 변경하세요.')
        return None
    frame=pd.DataFrame([catalog_display_record(r,user) for r in pool],columns=list(catalog_display_columns(user)))
    fp=hashlib.sha256(('|'.join(r['병원품목ID'] for r in pool)+'|'+q+'|'+major+'|'+middle+'|'+scope+'|'+str(only_active)+'|'+str(can_view_purchase_price(user))+'|table-v2').encode()).hexdigest()[:14]
    event=st.dataframe(frame,hide_index=True,use_container_width=True,height=470,row_height=36,
        on_select='rerun',selection_mode='single-row',key='one_catalog_grid_'+fp,
        column_config=catalog_display_config(user))
    ix=event.selection.rows
    if not ix:return None
    if ix[0]<0 or ix[0]>=len(pool):return None
    return pool[ix[0]]


def render_sidebar_hira():
    st.divider()
    st.markdown('<div style="text-align:center;font-weight:700">심평원 자동 점검현황</div>',unsafe_allow_html=True)
    try:
        _, logs=load('HIRA_Check_Log')
        if not logs:
            st.caption('점검 기록 없음');return
        r=logs[-1]; stamp=r.get('종료일시') or r.get('시작일시','')
        st.markdown('<div style="color:#c62828;font-weight:700;font-size:13px;text-align:center">'+escape(stamp.replace('T',' ')[:19])+'</div>',unsafe_allow_html=True)
        a,b=st.columns(2);centered_metric(a,'상한가 변경',r.get('신규승인대기') or '0');centered_metric(b,'확인 필요',r.get('확인필요') or '0')
        a,b=st.columns(2);centered_metric(a,'점검 코드',f"{r.get('점검코드') or '0'}/{r.get('대상코드') or '0'}");centered_metric(b,'조회 오류',r.get('조회오류') or '0')
        try:
            stale=(datetime.now(KST)-datetime.fromisoformat(stamp)).total_seconds()>26*3600
        except (ValueError,TypeError):stale=True
        if stale:
            st.warning('자동점검 기록이 26시간 이상 경과했거나 일시를 확인할 수 없습니다.')
    except Exception:st.caption('자동점검 기록을 불러오지 못했습니다.')


def dialog_done(message):
    refresh();st.session_state['hm_notice']=message;st.rerun()


@st.dialog('물품 신청',width='large')
def request_popup(user,item,dept):
    render_request_popup_body(user,item,dept)

def render_item_readonly_details(user,item,*,expanded=False):
    """신청·재고 상세에서도 USER에게는 병원 구입단가를 전송하지 않는다."""
    detail_groups = [
        [('규격','관리규격'),('품목ID','병원품목ID'),('사용부서','부서명')],
        [('OCS 수가코드','OCS_수가코드'),('OCS 표준코드','OCS_표준코드'),('심평원 코드','Hira_코드')],
        [('업체 제품명','업체_제품명'),('업체 규격','업체_규격'),('구입단가','업체_단가')],
        [('심평원 품명','Hira_품명'),('심평원 규격','Hira_규격'),('심평원 상한가','Hira_상한금액')],
        [('HIRA 적용일자','Hira_적용일자'),('대분류','대분류'),('중분류','중분류')],
        [('급여구분','Hira_구분'),('구입처','구입처명1'),('추가 구입처','구입처명2')],
    ]
    details = []
    for group in detail_groups:
        row = {}
        for label, field in group:
            if field=='업체_단가' and not can_view_purchase_price(user):continue
            value = safe_str(item.get(field))
            if value and value != '-':
                if field in ('업체_단가','Hira_상한금액'):value=catalog_amount(value)
                elif field=='Hira_적용일자':value=hira_normalized_date(value)
                row[label] = value
        if row: details.append(row)
    with st.expander('품목 상세정보 · 코드·부서·HIRA', expanded=expanded):
        for row in details:
            cols = st.columns(len(row), gap='small')
            for col, (label, value) in zip(cols, row.items()):
                col.caption(label)
                col.text(value)


def render_request_popup_body(user,item,dept,*,context='main'):
    st.markdown('**'+escape(item.get('관리품명',''))+'**')
    st.caption('신청부서: '+dept)
    render_item_readonly_details(user,item,expanded=True)
    if not safe_str(item.get('관리규격')): st.caption('관리규격: 미등록')
    prior=[r for r in visible_request_history(user,item['병원품목ID'],department_options(user).get(dept)) if r.get('처리상태') in ('신청','승인','출고')]
    if prior:
        st.warning(f'이 품목의 미완료 신청 {len(prior):,}건이 있습니다. 중복 신청 여부를 확인하세요.')
        with st.expander('기존 신청 내역',expanded=True):request_history_table(prior,height=min(220,75+35*len(prior)))
    try:unit,base,factor=pack_details(item,strict=True)
    except ValueError as exc:st.error(str(exc));return
    a,b,c=st.columns(3);centered_metric(a,'신청단위',unit);centered_metric(b,'포장수량',f'{factor:,} {base}');centered_metric(c,'재고단위',base)
    a,b=st.columns([1,3])
    qty=int(a.number_input(f'신청수량 ({unit})',min_value=1,max_value=100000000,step=1,value=1,key='hm_popup_qty_'+context+'_'+dept+'_'+item['병원품목ID']))
    memo=b.text_input('비고 (선택)',placeholder='긴급 요청, 사용 목적, 전달사항 등',max_chars=500,key='hm_popup_memo_'+context+'_'+dept+'_'+item['병원품목ID'])
    st.caption(f'{qty:,} {unit} = {qty*factor:,} {base}')
    request_headers,_=load_requests()
    missing=[k for k in ('환산수량','재고기준단위') if k not in request_headers]
    if missing:
        st.error('Hospital_Request 시트의 1행 마지막 빈 열에 다음 헤더를 추가한 후 데이터 동기화를 해주세요: '+', '.join(missing))
    if st.button('신청 확정',type='primary',disabled=bool(st.session_state.get('preview_user')) or bool(missing),use_container_width=True):
        try:
            require_real_session_write()
            principal=workflow_principal(user)
            if not principal or dept not in department_options(principal):raise PermissionError('신청부서 권한을 확인하세요.')
            _,ii=sheet_data('Hospital_Master');live=next((r for r in ii if r['병원품목ID']==item['병원품목ID']),None)
            if not live or not active(live['사용여부']) or pack_details(live,strict=True)!=(unit,base,factor):raise ValueError('품목 정보가 변경되었습니다. 다시 선택하세요.')
            if qty*factor>100000000:raise ValueError('환산수량 범위를 확인하세요.')
            h,_=sheet_data('Hospital_Request');require_columns(h,REQUEST_REQUIRED+['환산수량','재고기준단위'],'Hospital_Request')
            append_fields('Hospital_Request',{'신청ID':uuid.uuid4().hex,'신청일':now(),'부서코드':department_options(principal)[dept],'신청자사번':principal['사번'],'병원품목ID':item['병원품목ID'],'신청수량':qty,'신청단위':unit,'환산수량':factor,'재고기준단위':base,'처리상태':'신청','비고':delegated_memo(principal,memo,'신청')},h)
            dialog_done('물품 신청 완료')
        except (ValueError,PermissionError) as exc:st.error(str(exc))


@st.dialog('재고조사',width='large')
def stock_popup(user,item,dept):
    st.caption('품명: '+item.get('관리품명','')+' · 규격: '+item.get('관리규격','')+' · '+show_pack(item))
    render_item_readonly_details(user,item)
    render_inventory(user,preselected=item,selected_department=dept)


@st.dialog('품목 상세 및 수정',width='large')
def detail_popup(item):
    must_master()
    headers, rows = sheet_data('Hospital_Master')
    item_id = safe_str(item.get('병원품목ID'))
    matches = [r for r in rows if safe_str(r.get('병원품목ID')) == item_id]
    if not item_id or len(matches) != 1:
        st.error('선택 품목을 찾을 수 없습니다. 다시 조회해 주세요.')
        return
    render_master_item_editor(matches[0], headers=headers)


@st.dialog('심평원 조회',width='large')
def hira_popup():
    mode=st.radio('검색 기준',['품명','수입(판매)업소','심평원 코드'],horizontal=True)
    with st.form('hm_hira_search_form'):
        a,b=st.columns([4,1]);q=a.text_input('검색어',placeholder='품명 또는 코드');page=b.number_input('페이지',1,100,1)
        go=st.form_submit_button('검색',type='primary')
    if go:
        try:
            rows,total,more=official_search(q,mode,int(page)) if mode=='심평원 코드' else local_hira_search(q,mode,int(page))
            st.session_state['hm_hira_results']=(rows,total,more)
        except Exception as exc:st.session_state.pop('hm_hira_results',None);st.error(str(exc)[:180])
    rows,total,more=st.session_state.get('hm_hira_results',([],None,False))
    if rows:
        st.caption(f'검색 결과 {total if total is not None else len(rows):,}건 · 품명/업체 검색은 색인 기준')
        ev=st.dataframe(hira_result_frame(rows),hide_index=True,use_container_width=True,on_select='rerun',selection_mode='single-row',key='hm_hira_popup_'+hashlib.sha256(str(rows).encode()).hexdigest()[:12])
        if ev.selection.rows and st.button('선택 코드 최신 공식정보 확인'):
            try:st.dataframe(hira_result_frame(official_lookup(rows[ev.selection.rows[0]]['mcatCd'])),hide_index=True,use_container_width=True)
            except Exception as exc:st.error(str(exc)[:180])
    elif go:st.info('검색 결과가 없습니다.')



# OCS registration: same matching and review logic as HIRA API V11.
CSV = BASE_DIR / 'material' / 'hira_catalog_index.csv'


COLUMNS = ['mcatCd','itmNm','nomNm','unit','mnfEntpNm','impEntpNm','mxUnprc','adtStaDd','adtEndDd','source','kind']


EXTRA = {'slfBrdnRtCzaApvYn':'A','slfBrdnRtCzbApvYn':'B','slfBrdnRtCzeApvYn':'E','slfBrdnRtCzfApvYn':'F','essSelPayDpApvYn':'중복인정'}


RATE_LABELS = {'A':'50','B':'80','E':'90','F':'95'}


SEARCH = ['mcatCd','itmNm','nomNm','mnfEntpNm','impEntpNm','kind']


PORTAL_URL = 'https://biz.hira.or.kr/qyc/infmrm/tretMatCat.ndo'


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


DETAIL_FIELDS={**FIELD_NAMES, 'unit':'단위','payTpNm':'급여구분명','mdivCd':'중분류코드','mdivCdNm':'중분류명','ldivCd':'대분류코드','ldivCdNm':'대분류명','ldgrpCd':'대분류군코드','ldgrpCdNm':'대분류군명','ntcNo':'고시번호','engNm':'영문명','kind':'급여구분','source':'원본 출처'}


DETAIL_ORDER=['mcatCd','itmNm','nomNm','unit','matNm','mnfEntpNm','impEntpNm','adtStaDd','adtEndDd','tmcatPayTpCd','payTpNm','sellEptUnprc','mxUnprc','crspMcatCd','slfBrdnRtCzaApvYn','slfBrdnRtCzbApvYn','slfBrdnRtCzeApvYn','slfBrdnRtCzfApvYn','essSelPayDpApvYn','kind','source']


RS, US, STX, ETX = '\x1e', '\x1f', '\x02', '\x03'

def header_key(value):
    return re.sub(r'\s+', '', unicodedata.normalize('NFKC', str(value))).casefold()


def field_aliases(field):
    label = EXTRA[field]
    if label in RATE_LABELS:
        rate = RATE_LABELS[label]
        return [field, f'본인부담률{label}인정여부', f'본인부담률{rate}/100', f'본인부담률{rate}%', label]
    return [field, '중복인정여부', '중복인정']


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


def detail_table(records, expected=()):
    keys=list(dict.fromkeys([*expected,*(k for record in records for k in record)]))
    keys=[k for k in DETAIL_ORDER if k in keys]+[k for k in keys if k not in DETAIL_ORDER]
    labels={}
    for k in keys:
        label=DETAIL_FIELDS.get(k,k)
        labels[k]=label if label not in labels.values() else f'{label} ({k})'
    frame=pd.DataFrame([{labels[k]:str(record.get(k,'') or '') if k in record else '미제공' for k in keys} for record in records])
    return frame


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


def registration_rows(name):
    return sheet_data(name)


# Clipboard-only bulk registration. These helpers use the existing app's
# authorization, Google Sheets, unit conversion, and catalogue lock helpers.
BULK_ITEM_COLUMNS = {
    '관리품명 (OCS 품명)': '관리품명',
    '관리규격': '관리규격',
    '관리단위': '관리단위',
    '단위당수량': '관리단위당수량',
    '대분류': '대분류',
    '중분류': '중분류',
    '업체제품명': '업체_제품명',
    '주요사용부서': '부서명',
    '비고': '비고',
}
BULK_ITEM_MAX_ROWS = 500
BULK_ITEM_MAX_TEXT_BYTES = 2_000_000
BULK_ITEM_MAX_CELL_CHARS = 20_000
BULK_ITEM_BATCH_CANDIDATE_LIMIT = 5
BULK_ITEM_REQUIRED_HEADERS = (
    '병원품목ID', '관리품명', '관리규격', '관리단위', '관리단위당수량',
    '사용여부', 'Hira_코드', 'Hira_상한금액', 'OCS_수가코드', 'OCS_표준코드',
    '대분류', '중분류',
)
BULK_ITEM_OPTIONAL_HEADERS = (
    '업체_제품명', '부서명', '비고', '재고기준단위', 'OCS_한글명',
    '등록자', '수정자', '등록일', '수정일', '일괄등록ID', '일괄등록행ID',
)
BULK_ITEM_CANDIDATE_FIELDS = (
    '병원품목ID', '관리품명', '관리규격', '관리단위', '관리단위당수량',
    '재고기준단위', '대분류', '중분류', '업체_제품명', '부서명', '사용여부',
    'OCS_수가코드', 'OCS_표준코드', 'Hira_코드',
)


def _bulk_header_field(value):
    """Return an input field, the ignored row-number marker, or None."""
    label = safe_str(value).casefold().replace('\ufeff', '')
    label = label.replace('필수', '').replace('선택', '')
    label = re.sub(r'[\s_*·:：()（）\[\].]+', '', label)
    aliases = {
        '관리품명ocs품명': '관리품명', '관리품명': '관리품명', 'ocs품명': '관리품명',
        '관리규격': '관리규격', '규격': '관리규격',
        '관리단위': '관리단위', '단위': '관리단위',
        '단위당수량': '관리단위당수량', '관리단위당수량': '관리단위당수량',
        '대분류': '대분류', '중분류': '중분류',
        '업체제품명': '업체_제품명', '주요사용부서': '부서명', '부서명': '부서명',
        '비고': '비고', '재고기준단위': '재고기준단위',
        'no': '_number', '번호': '_number', '순번': '_number', '#': '_number',
    }
    return aliases.get(label)


def parse_bulk_item_text(text):
    """Read copied TSV cells, keeping quoted newlines, blanks, and source rows."""
    import csv
    import io
    import uuid

    if not isinstance(text, str):
        raise ValueError('구글시트에서 복사한 표를 붙여넣어 주세요.')
    if len(text.encode('utf-8')) > BULK_ITEM_MAX_TEXT_BYTES:
        raise ValueError('붙여넣기 내용이 너무 큽니다. 최대 2 MB씩 나누어 등록하세요.')
    reader = csv.reader(io.StringIO(text.lstrip('\ufeff'), newline=''), delimiter='\t', strict=True)
    columns = None
    header_present = False
    output = []
    try:
        while True:
            source_row = reader.line_num + 1
            try:
                raw_cells = next(reader)
            except StopIteration:
                break
            if any(len(cell) > BULK_ITEM_MAX_CELL_CHARS for cell in raw_cells):
                raise ValueError(f'{source_row}행: 한 셀은 최대 {BULK_ITEM_MAX_CELL_CHARS:,}자까지 입력할 수 있습니다.')
            cells = [safe_str(cell) for cell in raw_cells]
            if not any(cells):
                continue
            header_fields = [_bulk_header_field(cell) for cell in cells]
            recognised = sum(field is not None and field != '_number' for field in header_fields)
            looks_like_header = '관리품명' in header_fields and (recognised > 1 or len(header_fields) == 1)
            if columns is None:
                if looks_like_header:
                    unknown = [cell or '(빈 헤더)' for cell, field in zip(cells, header_fields) if field is None]
                    if unknown:
                        raise ValueError('알 수 없는 붙여넣기 헤더: ' + ', '.join(unknown))
                    if len(set(header_fields)) != len(header_fields):
                        raise ValueError('붙여넣기 헤더에 같은 항목이 두 번 포함되어 있습니다.')
                    columns = header_fields
                    header_present = True
                    continue
                columns = list(BULK_ITEM_COLUMNS.values())
                # Numeric material names in normal nine-column rows are retained.
                if len(cells) == len(columns) + 1 and (re.fullmatch(r'[1-9]\d*', cells[0]) or cells[0].casefold() in ('예시', 'example')):
                    columns = ['_number'] + columns
            elif looks_like_header and all(field is not None for field in header_fields):
                raise ValueError(f'{source_row}행: 데이터 중간에 헤더가 다시 포함되어 있습니다. 반복 헤더를 삭제하세요.')
            if len(cells) != len(columns):
                raise ValueError(f'{source_row}행: 열이 {len(cells)}개입니다. {len(columns)}개 열을 빈 셀까지 포함하여 다시 복사하세요.')
            if '_number' in columns:
                number_index = columns.index('_number')
                number = cells[number_index]
                if number.casefold() in ('예시', 'example'):
                    continue
                if not any(cell for index, cell in enumerate(cells) if index != number_index):
                    continue
                if not header_present and not re.fullmatch(r'[1-9]\d*', number):
                    raise ValueError(f'{source_row}행: 헤더 없는 번호 열에는 양의 정수를 사용하세요.')
            fields = {field: '' for field in BULK_ITEM_COLUMNS.values()}
            for field, cell in zip(columns, cells):
                if field != '_number':
                    fields[field] = cell
            fields['_bulk_id'] = uuid.uuid4().hex
            fields['_source_row'] = source_row
            output.append(fields)
            if len(output) > BULK_ITEM_MAX_ROWS:
                raise ValueError(f'한 번에 최대 {BULK_ITEM_MAX_ROWS}개 품목까지 붙여넣을 수 있습니다.')
    except csv.Error as exc:
        raise ValueError('표의 따옴표 또는 줄바꿈 형식을 읽지 못했습니다. 셀 범위를 다시 복사해 주세요.') from exc
    return output


def _bulk_normalise_departments(value, department_rows):
    """Accept current active department names/codes; do not infer a default."""
    tokens = [token.strip() for token in re.split(r'[,，;\r\n]', safe_str(value)) if token.strip()]
    if not tokens:
        return '', [], ['주요사용부서 미지정: 부서별 사용품목에 표시하려면 부서를 지정하세요.']
    aliases = {}
    for row in department_rows:
        if not active(row.get('사용여부')):
            continue
        name = safe_str(row.get('부서명'))
        if not name:
            continue
        for alias in (name, safe_str(row.get('부서코드'))):
            if alias:
                aliases.setdefault(alias.casefold(), set()).add(name)
    names, errors, warnings = [], [], []
    all_selected = False
    for token in tokens:
        if normalize(token) in {'전부서', '전체부서', '모든부서', '전체'}:
            all_selected = True
            continue
        matches = aliases.get(token.casefold(), set())
        if len(matches) != 1:
            errors.append(f"주요사용부서 '{token}': {'이름 또는 코드가 중복되어 있습니다' if matches else '현재 사용 중인 부서명 또는 부서코드가 아닙니다'}.")
            continue
        name = next(iter(matches))
        if name not in names:
            names.append(name)
    if all_selected:
        if names:
            warnings.append('전부서와 개별 부서가 함께 입력되어 전부서로 등록됩니다.')
        return '전부서', errors, warnings
    return ', '.join(names), errors, warnings


def _bulk_item_fields(row, department_rows):
    """Canonical editable values plus explicit code-less registration defaults."""
    fields = {field: safe_str(row.get(field)) for field in BULK_ITEM_COLUMNS.values()}
    fields['재고기준단위'] = safe_str(row.get('재고기준단위')).upper()
    fields['관리단위'] = fields['관리단위'].upper()
    errors, warnings = [], []
    for field, value in fields.items():
        if len(value) > BULK_ITEM_MAX_CELL_CHARS:
            errors.append(f'{field}: 한 셀은 최대 {BULK_ITEM_MAX_CELL_CHARS:,}자까지 입력할 수 있습니다.')
    if not fields['관리품명']:
        errors.append('관리품명(OCS 품명)은 필수입니다.')
    elif not normalize(fields['관리품명']):
        errors.append('관리품명에는 한글, 영문 또는 숫자를 포함해 주세요.')
    for field in ('OCS_수가코드', 'OCS_표준코드', 'Hira_코드'):
        if safe_str(row.get(field)):
            errors.append('OCS/HIRA 코드가 있는 품목은 개별 신규등록을 이용하세요.')
            break

    unit = fields['관리단위']
    raw_factor = fields['관리단위당수량']
    factor = None
    if raw_factor:
        try:
            if not re.fullmatch(r'(?:[1-9]\d*|[1-9]\d{0,2}(?:,\d{3})+)', raw_factor):
                raise ValueError('잘못된 정수 또는 쉼표 표기')
            factor = posint(raw_factor)
            fields['관리단위당수량'] = str(factor)
        except ValueError:
            errors.append('단위당수량은 1부터 100,000,000까지의 정수로 입력하세요.')
    elif unit in ('BOX', 'PACK', 'BAG', 'CASE', 'SET', 'KIT', 'ROLL'):
        errors.append('포장단위 품목은 단위당수량을 직접 입력해야 합니다. 빈 값을 1로 처리하지 않습니다.')
    elif unit:
        factor = 1
        fields['관리단위당수량'] = '1'

    if not unit:
        if fields['재고기준단위'] or (factor is not None and factor != 1):
            errors.append('관리단위 없이 단위당수량 환산 또는 재고기준단위를 지정할 수 없습니다.')
        warnings.append('관리단위 미지정: 기초등록은 가능하며 신청·재고처리 전에 단위 설정이 필요합니다.')
    elif factor is not None:
        try:
            if factor > 1 and fields['재고기준단위'] == unit:
                raise ValueError('단위당수량이 1보다 크면 재고기준단위를 관리단위와 다르게 지정하세요.')
            # Reuse existing conversion rules, including boxed-unit EA inference.
            _, base, checked_factor = pack_details(fields, strict=True)
            fields['재고기준단위'] = base
            fields['관리단위당수량'] = str(checked_factor)
        except ValueError as exc:
            errors.append(safe_str(exc))

    departments_value, dept_errors, dept_warnings = _bulk_normalise_departments(fields['부서명'], department_rows)
    fields['부서명'] = departments_value
    errors.extend(dept_errors)
    warnings.extend(dept_warnings)
    fields.update({'사용여부': 'Y', 'OCS_수가코드': '', 'OCS_표준코드': '',
                   'Hira_코드': '', 'Hira_상한금액': '', 'OCS_한글명': fields['관리품명']})
    return fields, errors, warnings


def review_bulk_items(rows, master_rows, department_rows):
    """Review only the selected rows. All existing items, including N, are compared."""
    from difflib import SequenceMatcher

    rows = list(rows)
    master_rows = list(master_rows)
    department_rows = list(department_rows)
    if len(rows) > BULK_ITEM_MAX_ROWS:
        raise ValueError(f'한 번에 최대 {BULK_ITEM_MAX_ROWS}개 품목까지 등록할 수 있습니다.')
    existing_by_name = {}
    for record in master_rows:
        name = normalize(record.get('관리품명'))
        if name:
            existing_by_name.setdefault(name, []).append(record)
    similar_by_name = {}
    snapshots = {}
    reviews = []
    ids = [safe_str(row.get('_bulk_id')) for row in rows]
    for offset, row in enumerate(rows, 1):
        fields, errors, warnings = _bulk_item_fields(row, department_rows)
        row_id = safe_str(row.get('_bulk_id'))
        if not row_id or not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', row_id) or ids.count(row_id) != 1:
            errors.append('붙여넣기 행 식별자가 없거나 중복되었습니다. 표를 다시 불러오세요.')
        review = {'row_id': row_id, 'source_row': row.get('_source_row', offset),
                  'fields': fields, 'errors': errors, 'warnings': warnings, 'candidates': [],
                  'batch_exact_count': 0, 'batch_variant_count': 0}
        name, spec = normalize(fields['관리품명']), normalize(fields['관리규격'])
        if name not in similar_by_name:
            similar = []
            for existing_name, records in existing_by_name.items():
                if name == existing_name or min(len(name), len(existing_name)) < 4:
                    continue
                matcher = SequenceMatcher(None, name, existing_name, autojunk=False)
                if name in existing_name or existing_name in name or (
                    matcher.real_quick_ratio() >= .72 and matcher.quick_ratio() >= .72 and matcher.ratio() >= .72
                ):
                    similar.extend(records)
            similar_by_name[name] = similar
        for record in existing_by_name.get(name, []) + similar_by_name[name]:
            same_name = name == normalize(record.get('관리품명'))
            exact = same_name and spec == normalize(record.get('관리규격'))
            identity = id(record)
            if identity not in snapshots:
                snapshots[identity] = {field: safe_str(record.get(field)) for field in BULK_ITEM_CANDIDATE_FIELDS}
            snapshot = snapshots[identity]
            review['candidates'].append({
                'kind': 'existing_exact' if exact else ('existing_variant' if same_name else 'existing_similar'),
                'item_id': snapshot['병원품목ID'], 'name': snapshot['관리품명'],
                'spec': snapshot['관리규격'], 'unit': snapshot['관리단위'],
                'enabled': snapshot['사용여부'], 'snapshot': snapshot,
            })
        exacts = [candidate['item_id'] or '(ID 없음)' for candidate in review['candidates']
                  if candidate['kind'] == 'existing_exact']
        variants = [candidate['item_id'] or '(ID 없음)' for candidate in review['candidates']
                    if candidate['kind'] == 'existing_variant']
        similar = [candidate['item_id'] or '(ID 없음)' for candidate in review['candidates']
                   if candidate['kind'] == 'existing_similar']
        if exacts:
            errors.append('기존 동일 품명·규격이 있습니다(사용중지 포함): ' + ', '.join(exacts) + '. 개별 신규등록에서 확인하세요.')
        if variants:
            warnings.append('기존에 같은 품명·다른 규격이 있습니다: ' + ', '.join(variants) + '. 규격을 확인하세요.')
        if similar:
            warnings.append('기존에 유사한 품명이 있습니다: ' + ', '.join(similar) + '. 실제로 다른 품목인지 확인하세요.')
        reviews.append(review)

    # Only rows the caller selected for this save participate in batch duplicates.
    for review in reviews:
        name, spec = normalize(review['fields']['관리품명']), normalize(review['fields']['관리규격'])
        if not name:
            continue
        exact_rows, variant_rows = [], []
        for other in reviews:
            if other is review or normalize(other['fields']['관리품명']) != name:
                continue
            exact = spec == normalize(other['fields']['관리규격'])
            (exact_rows if exact else variant_rows).append(str(other['source_row']))
            counter = 'batch_exact_count' if exact else 'batch_variant_count'
            review[counter] += 1
            # Every selected row is bound by the signature below. Only a small
            # sample is copied into the comparison display to avoid N² tables.
            if review[counter] <= BULK_ITEM_BATCH_CANDIDATE_LIMIT:
                review['candidates'].append({
                    'kind': 'batch_exact' if exact else 'batch_variant',
                    'row_id': other['row_id'], 'source_row': other['source_row'],
                    'name': other['fields']['관리품명'], 'spec': other['fields']['관리규격'],
                    'unit': other['fields']['관리단위'],
                    'snapshot': {field: other['fields'].get(field, '') for field in BULK_ITEM_CANDIDATE_FIELDS},
                })
        def row_references(values):
            return ', '.join(values[:20]) + (f' 외 {len(values) - 20}행' if len(values) > 20 else '')
        if exact_rows:
            review['errors'].append('선택한 표 안에 동일 품명·규격이 있습니다: 원본 ' + row_references(exact_rows) + '행. 한 행만 선택하세요.')
        if variant_rows:
            review['warnings'].append('선택한 표 안에 같은 품명·다른 규격이 있습니다: 원본 ' + row_references(variant_rows) + '행.')
        review['candidates'].sort(key=lambda candidate: (
            candidate['kind'], candidate.get('item_id', ''), candidate.get('row_id', ''),
            candidate['name'], candidate['spec'],
        ))
    return reviews


def build_bulk_review_signature(reviews):
    """Bind the selected inputs and their current duplicate-candidate snapshots."""
    import hashlib
    import json

    payload = [{key: review[key] for key in ('row_id', 'source_row', 'fields', 'errors', 'warnings', 'candidates')}
               for review in reviews]
    return hashlib.sha256(json.dumps(payload, ensure_ascii=False, sort_keys=True,
                                     separators=(',', ':'), default=str).encode('utf-8')).hexdigest()


def _bulk_require_master():
    must_master()
    require_real_session_write()
    if st.session_state.get('forced_change') or st.session_state.get('hm_user_mode'):
        raise PermissionError('MASTER 본인 업무 화면에서 등록하세요.')
    if not safe_str(st.session_state.get('employee_id')):
        raise PermissionError('로그인 정보를 확인한 뒤 다시 등록하세요.')


def save_bulk_registration(rows, reviewed_signature, batch_id):
    """Append one reviewed batch; never retry a possibly committed network write."""
    _bulk_require_master()
    rows = [dict(row) for row in rows]
    if not rows or len(rows) > BULK_ITEM_MAX_ROWS:
        raise ValueError(f'등록할 품목을 1개부터 {BULK_ITEM_MAX_ROWS}개까지 선택하세요.')
    batch_id = safe_str(batch_id)
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', batch_id):
        raise ValueError('일괄등록 식별자가 올바르지 않습니다. 붙여넣기 작업을 다시 시작하세요.')
    row_ids = [safe_str(row.get('_bulk_id')) for row in rows]
    if len(set(row_ids)) != len(row_ids) or any(not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', row_id) for row_id in row_ids):
        raise ValueError('붙여넣기 행 식별자가 없거나 중복되었습니다. 표를 다시 불러오세요.')

    with catalog_write_lock():
        _bulk_require_master()
        headers, master_rows = sheet_data('Hospital_Master')
        require_columns(headers, BULK_ITEM_REQUIRED_HEADERS, 'Hospital_Master')
        live_ids = [safe_str(record.get('병원품목ID')) for record in master_rows]
        if any(not item_id for item_id in live_ids) or len(set(live_ids)) != len(live_ids):
            raise ValueError('Hospital_Master에 품목ID가 없거나 중복된 행이 있습니다. 기존 데이터를 정리한 뒤 다시 등록하세요.')
        department_headers, department_rows = sheet_data('Dept')
        require_columns(department_headers, DEPT_REQUIRED, 'Dept')

        committed = [record for record in master_rows if safe_str(record.get('일괄등록ID')) == batch_id]
        if committed:
            committed_ids = [safe_str(record.get('일괄등록행ID')) for record in committed]
            if len(committed_ids) != len(row_ids) or set(committed_ids) != set(row_ids) or len(set(committed_ids)) != len(committed_ids):
                raise ValueError('이 일괄등록의 일부 또는 다른 행이 이미 저장되었습니다. 등록 결과를 확인한 뒤 새 작업으로 진행하세요.')
            by_row = {safe_str(record.get('일괄등록행ID')): record for record in committed}
            # Compare canonical inputs, not duplicate review against the rows this
            # same batch already created. A response lost after commit is safe.
            for row in rows:
                fields, field_errors, _ = _bulk_item_fields(row, department_rows)
                record = by_row[safe_str(row.get('_bulk_id'))]
                if field_errors or not safe_str(record.get('병원품목ID')) or any(safe_str(record.get(field)) != value for field, value in fields.items()):
                    raise ValueError('이 일괄등록의 저장값과 현재 입력이 다릅니다. 등록 결과를 확인하고 기존 품목에서 수정하세요.')
            refresh()
            return [{'row_id': row_id, 'iid': safe_str(by_row[row_id]['병원품목ID'])} for row_id in row_ids]

        reviews = review_bulk_items(rows, master_rows, department_rows)
        errors = [(review['source_row'], error) for review in reviews for error in review['errors']]
        if errors:
            shown = '\n'.join(f'원본 {source_row}행: {error}' for source_row, error in errors[:10])
            if len(errors) > 10:
                shown += f'\n외 {len(errors) - 10}건. 검토표에서 모두 수정하세요.'
            raise ValueError(shown)
        if not reviewed_signature or build_bulk_review_signature(reviews) != reviewed_signature:
            raise ValueError('선택한 입력 또는 기존품목 비교 내용이 변경되었습니다. 검토를 다시 실행한 뒤 등록하세요.')

        new_headers = list(headers)
        new_headers.extend(field for field in BULK_ITEM_OPTIONAL_HEADERS if field not in new_headers)
        stamp = now()
        employee_id = safe_str(st.session_state.get('employee_id'))
        first_id = next_id(master_rows)
        first_number = int(first_id[1:])
        appended = []
        result = []
        for offset, review in enumerate(reviews):
            iid = 'H' + str(first_number + offset).zfill(4)
            fields = dict(review['fields'])
            fields.update({'병원품목ID': iid, '등록자': employee_id, '수정자': employee_id,
                           '등록일': stamp, '수정일': stamp, '일괄등록ID': batch_id,
                           '일괄등록행ID': review['row_id']})
            appended.append([safe_str(fields.get(header)) for header in new_headers])
            result.append({'row_id': review['row_id'], 'iid': iid})

        start_row = max((int(record.get('_row', index + 2)) for index, record in enumerate(master_rows)), default=1) + 1
        end_row = start_row + len(appended) - 1
        worksheet = ws('Hospital_Master')
        _bulk_require_master()
        # Validation and stale-review checks finish before any grid or value write.
        if len(new_headers) > worksheet.col_count:
            worksheet.add_cols(len(new_headers) - worksheet.col_count)
        if end_row > worksheet.row_count:
            worksheet.add_rows(end_row - worksheet.row_count)
        operations = []
        if len(new_headers) != len(headers):
            operations.append({'range': f'{colref(len(headers) + 1)}1:{colref(len(new_headers))}1',
                               'values': [new_headers[len(headers):]]})
        operations.append({'range': f'A{start_row}:{colref(len(new_headers))}{end_row}', 'values': appended})
        # A single RAW values batch writes the new optional headers and all rows;
        # existing rows and unknown columns are not rewritten. Do not retry here.
        worksheet.batch_update(operations, value_input_option='RAW')
        refresh()
        return result


def save_registration(fields, chosen, *, force=False, reason='', reviewed_signature=''):
    must_master()
    if st.session_state.get('forced_change') or st.session_state.get('hm_user_mode'):
        raise PermissionError('MASTER 본인 업무 화면에서 등록하세요.')
    fields = dict(fields)
    official_fields = {}
    live = {}
    if chosen:
        live = verified_index_selection(chosen, official_lookup(chosen['mcatCd']))
        official_fields = hira_official_fields(live)
        if not all(official_fields.get(k) for k in ('Hira_코드','Hira_품명','Hira_적용일자')):
            raise ValueError('공식정보 필수 항목을 확인할 수 없습니다.')
        previous = hira_official_fields(chosen)
        if any(official_fields.get(k)!=previous.get(k) for k in ('Hira_상한금액','Hira_적용일자','Hira_종료일자','Hira_구분','Hira_단위')):
            raise ValueError('공식정보가 변경되었습니다. 최신 공식정보 확인 후 다시 검토하세요.')
    else:
        # Preserve existing material workflow for items without a HIRA code.
        fields['Hira_코드'] = ''
    with catalog_write_lock():
        headers, rows = registration_rows('Hospital_Master')
        required = {'병원품목ID','관리품명','관리규격','관리단위','관리단위당수량','사용여부','Hira_코드','Hira_상한금액','OCS_수가코드','OCS_표준코드','대분류','중분류'}
        if not required.issubset(headers): raise ValueError('Hospital_Master 필수 헤더를 확인하세요.')
        if not safe_str(fields.get('관리품명')): raise ValueError('관리품명(OCS 품명)을 입력하세요.')
        if fields.get('관리단위'): pack_details(fields, strict=True)
        elif str(fields.get('관리단위당수량','1'))!='1' or fields.get('재고기준단위'): raise ValueError('관리단위 없이 포장환산을 지정할 수 없습니다.')
        candidates = registration_candidates(rows, live, fields)
        if comparison_signature(candidates)!=reviewed_signature: raise ValueError('기존 등록품목 목록이 변경되었습니다. 비교표를 다시 확인하세요.')
        if any(x[3] for x in candidates): raise ValueError('동일 OCS 수가코드가 이미 등록되어 있습니다. 신규 수가코드를 입력하세요.')
        if any(x[4] for x in candidates) and not force: raise ValueError('동일 관리품명·규격이 있습니다. 신규등록이 필요하면 강제등록을 선택하세요.')
        if force and (not reason.strip() or '비고' not in headers): raise ValueError('강제등록 사유 및 Hospital_Master 비고 컬럼을 확인하세요.')
        if force: fields['비고'] = (fields.get('비고','')+' | ' if fields.get('비고') else '')+'[강제등록] '+reason.strip()
        must_master()
        stamp=now(); eid=st.session_state.employee_id; iid=next_id(rows)
        fields={**fields,**official_fields,'병원품목ID':iid,'OCS_한글명':fields['관리품명'],'등록자':eid,'수정자':eid,'등록일':stamp,'수정일':stamp}
        append_fields('Hospital_Master',fields,headers)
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
                    hits=[r for r in official_lookup(code) if safe_str(r.get('mcatCd')).upper()==code and (not r.get('adtStaDd') or hira_normalized_date(r.get('adtStaDd'))<=today) and (not r.get('adtEndDd') or hira_normalized_date(r.get('adtEndDd'))>=today)]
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
                selected=verified_index_selection(hits[ix],official_lookup(hits[ix]['mcatCd']))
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


def bulk_registration_rerun():
    """Keep registration open for draft edits; support non-dialog callers as well."""
    try:
        st.rerun(scope='fragment')
    except (TypeError, st.errors.StreamlitAPIException):
        st.rerun()


def bulk_registration_result(expected, batch_id):
    """Read-only reconciliation after an uncertain save response."""
    must_master()
    _,rows=sheet_data('Hospital_Master')
    result=[]
    for review in expected:
        matches=[r for r in rows if safe_str(r.get('일괄등록ID'))==batch_id
                 and safe_str(r.get('일괄등록행ID'))==review['row_id']]
        if len(matches)>1:raise ValueError('같은 등록표식이 중복되어 있습니다. 등록된 품목을 확인해 주세요.')
        if not matches:continue
        row=matches[0]
        if not safe_str(row.get('병원품목ID')) or any(safe_str(row.get(k))!=safe_str(v) for k,v in review['fields'].items()):
            raise ValueError('등록된 품목의 내용이 검토 내용과 다릅니다. 품목상세에서 확인해 주세요.')
        result.append({'row_id':review['row_id'],'iid':row['병원품목ID']})
    if result and len(result)!=len(expected):
        raise ValueError('일부 품목의 등록만 확인되었습니다. 추가 등록 전에 현재 등록목록을 확인해 주세요.')
    return result


def render_bulk_registration():
    must_master()
    if st.session_state.get('forced_change'):
        st.warning('비밀번호 변경을 마친 후 등록해 주세요.');return
    prefix='hm_bulk_'+safe_str(st.session_state.get('employee_id'))
    draft=st.session_state.setdefault(prefix,{'rows':[],'epoch':0,'batch_id':uuid.uuid4().hex,'review':None,'saved':[]})
    fields=list(BULK_ITEM_COLUMNS.values())+['재고기준단위']
    labels={value:key for key,value in BULK_ITEM_COLUMNS.items()}
    labels['재고기준단위']='재고기준단위 (필요 시)'

    def change_rows(rows):
        draft['rows']=rows;draft['epoch']+=1;draft['review']=None

    def finish_save(result, current_rows):
        saved_ids={r['row_id'] for r in result}
        names={r['_bulk_id']:safe_str(r.get('관리품명')) for r in current_rows}
        draft['saved']=[{'품목ID':r['iid'],'관리품명':names.get(r['row_id'],'')} for r in result]
        change_rows([r for r in current_rows if r['_bulk_id'] not in saved_ids])
        draft['batch_id']=uuid.uuid4().hex
        draft.pop('pending_save',None)
        refresh()
        st.session_state['hm_notice']=f'{len(result):,}개 품목 일괄등록 완료'

    st.caption('OCS·HIRA 코드가 없는 품목을 여러 개 등록합니다. 코드가 있는 품목은 개별 등록을 이용하세요.')
    pending=draft.get('pending_save')
    if pending:
        st.warning('직전 저장 응답을 확인하지 못했습니다. 등록 결과를 먼저 확인해 주세요.')
        if st.button('등록 결과 확인',key=prefix+'_reconcile',type='primary'):
            try:
                result=bulk_registration_result(pending['reviews'],draft['batch_id'])
                if result:
                    finish_save(result,pending['current_rows'])
                else:
                    draft.pop('pending_save',None);draft['review']=None
                    draft['message']='해당 등록 건은 조회되지 않았습니다. 내용을 다시 검토한 후 같은 목록으로 등록해 주세요.'
                bulk_registration_rerun()
            except (ValueError,PermissionError) as exc:st.error(str(exc))
            except Exception:
                LOGGER.exception('Bulk registration result lookup failed')
                st.error('등록 결과를 조회하지 못했습니다. 연결 상태를 확인한 뒤 다시 조회해 주세요.')
        return

    if draft.pop('message',''):
        st.info('저장된 품목이 확인되지 않았습니다. 현재 목록을 다시 검토한 후 등록할 수 있습니다.')
    if draft['saved']:
        st.success(f"최근 {len(draft['saved']):,}개 품목 등록 완료")
        with st.expander('등록된 품목ID 확인'):
            st.dataframe(pd.DataFrame(draft['saved']),hide_index=True,use_container_width=True)
    st.markdown('#### ① 구글시트 데이터 붙여넣기')
    st.caption('관리품명부터 비고까지 9개 열의 실제 품목 행을 복사하세요. 상단 안내와 예시 행은 제외하세요. 최대 500행입니다.')
    # Submit clipboard text and the click together. A normal text_area commits
    # on blur, so disabling its button from the old server value loses the
    # user's first paste-and-click. Keep the submit enabled and validate here.
    with st.form(prefix+'_paste_form',clear_on_submit=False,border=False):
        pasted=st.text_area('표 붙여넣기',height=130,max_chars=500000,key=prefix+'_paste',
                           placeholder='관리품명 → 관리규격 → 관리단위 → 단위당 수량 → 대분류 → 중분류 → 업체 제품명 → 주요 사용부서 → 비고')
        if draft['rows']:st.caption('다시 불러오면 현재 검토표를 새 내용으로 교체합니다.')
        load_requested=st.form_submit_button('품목 불러오기',type='primary')
    if load_requested:
        try:
            parsed=parse_bulk_item_text(pasted)
            if not parsed:raise ValueError('불러올 품목이 없습니다. 실제 품목 행을 복사해 주세요.')
            change_rows([{**row,'_selected':True} for row in parsed])
            draft['batch_id']=uuid.uuid4().hex;draft['saved']=[]
            st.session_state[prefix]=draft
            # Render the preview in this submit run; another fragment rerun
            # would interrupt the immediate result and is unnecessary here.
            st.success(f'{len(parsed):,}개 품목을 불러왔습니다. 아래 표에서 내용을 확인해 주세요.')
        except ValueError as exc:st.error(str(exc))
    if not draft['rows']:return

    st.markdown('#### ② 표에서 수정하고 등록할 품목 선택')
    st.caption('수량 일부나 규격이 다르면 행을 복제해 나누세요. BOX의 포장수량 공란은 확인이 필요합니다.')
    rows=draft['rows']
    table=pd.DataFrame([{'선택':bool(r.get('_selected',True)),**{field:safe_str(r.get(field)) for field in fields}} for r in rows])
    config={'선택':st.column_config.CheckboxColumn('선택',width=50)}
    for field in fields:
        width=280 if field=='관리품명' else (200 if field=='비고' else 150 if field=='재고기준단위' else 110)
        hint='BOX/PACK은 EA로 자동 환산합니다. SET 등 복합 단위는 실제 재고기준단위를 입력하세요.' if field=='재고기준단위' else None
        config[field]=st.column_config.TextColumn(labels[field],width=width,help=hint)
    edited=st.data_editor(table,hide_index=True,use_container_width=True,height=350,row_height=32,num_rows='fixed',
                          column_config=config,key=prefix+'_editor_'+str(draft['epoch']))
    current=[]
    for original,values in zip(rows,edited.to_dict('records')):
        clean={k:('' if v is None or isinstance(v,float) and pd.isna(v) else safe_str(v)) for k,v in values.items() if k in fields}
        current.append({**original,**clean,'_selected':bool(values.get('선택'))})
    selected=[r for r in current if r['_selected']]
    st.caption(f'전체 {len(current):,}개 · 선택 {len(selected):,}개')
    a,b,c,d=st.columns(4)
    if a.button('전체선택',key=prefix+'_all',use_container_width=True):
        change_rows([{**r,'_selected':True} for r in current]);bulk_registration_rerun()
    if b.button('선택 해제',key=prefix+'_none',use_container_width=True):
        change_rows([{**r,'_selected':False} for r in current]);bulk_registration_rerun()
    if c.button('선택 행 복제',key=prefix+'_clone',use_container_width=True,disabled=not selected):
        if len(current)+len(selected)>500:st.warning('한 번에 검토할 수 있는 최대 행 수는 500개입니다.')
        else:
            clones=[{**r,'_bulk_id':uuid.uuid4().hex,'_selected':True} for r in selected]
            change_rows([{**r,'_selected':False} for r in current]+clones);bulk_registration_rerun()
    if d.button('선택 행 제외',key=prefix+'_remove',use_container_width=True,disabled=not selected):
        change_rows([r for r in current if not r['_selected']]);bulk_registration_rerun()

    _,catalog_rows=catalog()
    _,dept_rows=departments()
    with st.expander('선택한 행의 빈칸 일괄 채우기'):
        a,b,c=st.columns(3)
        dept_names=sorted({safe_str(r.get('부서명')) for r in dept_rows if active(r.get('사용여부')) and safe_str(r.get('부서명')) not in ('','전부서')})
        dept_options=['적용하지 않음','전부서',*dept_names]
        if st.session_state.get(prefix+'_default_dept') not in dept_options:st.session_state[prefix+'_default_dept']='적용하지 않음'
        default_dept=a.selectbox('기본 사용부서',dept_options,key=prefix+'_default_dept')
        majors=sorted({safe_str(r.get('대분류')) for r in catalog_rows+current if safe_str(r.get('대분류'))})
        major_options=['적용하지 않음',*majors]
        if st.session_state.get(prefix+'_default_major') not in major_options:st.session_state[prefix+'_default_major']='적용하지 않음'
        default_major=b.selectbox('기본 대분류',major_options,key=prefix+'_default_major')
        middles=sorted({safe_str(r.get('중분류')) for r in catalog_rows+current if safe_str(r.get('중분류'))
                        and (default_major=='적용하지 않음' or r.get('대분류')==default_major)})
        middle_options=['적용하지 않음',*middles]
        if st.session_state.get(prefix+'_default_middle') not in middle_options:st.session_state[prefix+'_default_middle']='적용하지 않음'
        default_middle=c.selectbox('기본 중분류',middle_options,key=prefix+'_default_middle')
        st.caption('이미 입력한 값은 유지합니다. 중분류는 선택한 대분류와 일치하는 행에 적용됩니다.')
        if st.button('선택 행의 빈칸에 적용',key=prefix+'_fill',disabled=not selected):
            filled=[]
            for row in current:
                row=dict(row)
                if row['_selected']:
                    for field,value in [('부서명',default_dept),('대분류',default_major)]:
                        if not safe_str(row.get(field)) and value!='적용하지 않음':row[field]=value
                    if (not safe_str(row.get('중분류')) and default_middle!='적용하지 않음'
                            and default_major!='적용하지 않음' and row.get('대분류')==default_major):
                        row['중분류']=default_middle
                filled.append(row)
            change_rows(filled);bulk_registration_rerun()

    st.markdown('#### ③ 선택한 품목 검토 및 등록')
    signature=hashlib.sha256(json.dumps([{k:r.get(k,'') for k in ['_bulk_id',*fields]} for r in selected],
                                       ensure_ascii=False,sort_keys=True).encode()).hexdigest()
    if st.button(f'선택한 {len(selected):,}개 품목 검토',key=prefix+'_review',disabled=not selected):
        try:
            must_master()
            _,live=registration_rows('Hospital_Master')
            dh,live_depts=sheet_data('Dept');require_columns(dh,DEPT_REQUIRED,'Dept')
            reviews=review_bulk_items(selected,live,live_depts)
            draft['review']={'input_signature':signature,'signature':build_bulk_review_signature(reviews),'rows':reviews}
        except (ValueError,PermissionError) as exc:st.error(str(exc));draft['review']=None
        except Exception:
            LOGGER.exception('Bulk registration review failed')
            st.error('기존 품목과 부서 정보를 조회하지 못했습니다. 다시 검토해 주세요.');draft['review']=None
    review=draft.get('review')
    if not review or review['input_signature']!=signature:
        if review:st.info('선택 또는 입력 내용이 바뀌었습니다. 다시 검토해 주세요.')
        return
    reviews=review['rows']
    invalid=sum(bool(r['errors']) for r in reviews)
    a,b,c=st.columns(3)
    centered_metric(a,'선택',f'{len(reviews):,}')
    centered_metric(b,'등록 가능',f'{len(reviews)-invalid:,}')
    centered_metric(c,'입력 보완',f'{invalid:,}')
    positions={r['_bulk_id']:i+1 for i,r in enumerate(current)}
    st.dataframe(pd.DataFrame([{'목록행':positions[r['row_id']],'관리품명':r['fields'].get('관리품명',''),
        '관리단위':r['fields'].get('관리단위',''),'단위당 수량':r['fields'].get('관리단위당수량',''),
        '재고기준단위':r['fields'].get('재고기준단위',''),
        '결과':'보완 필요' if r['errors'] else '등록 가능 · 확인사항 있음' if r['warnings'] else '등록 가능',
        '확인사항':' / '.join(r['errors']+r['warnings'])} for r in reviews]),hide_index=True,use_container_width=True,height=220)
    candidates=[]
    for r in reviews:
        for candidate in r['candidates']:
            item=candidate.get('snapshot',candidate)
            source='이번 목록 '+str(positions.get(candidate.get('row_id'),''))+'행' if candidate.get('kind','').startswith('batch_') else '기존 품목'
            candidates.append({'목록행':positions[r['row_id']],'비교대상':source,'품목ID':item.get('병원품목ID',''),
                '기존 품명':item.get('관리품명',''),'규격':item.get('관리규격',''),'단위':item.get('관리단위',''),
                '포장':item.get('관리단위당수량',''),'사용여부':item.get('사용여부','')})
    if candidates:
        with st.expander('동일·유사 품목 확인',expanded=True):
            st.dataframe(pd.DataFrame(candidates),hide_index=True,use_container_width=True,height=200)
    if invalid:
        st.info('보완이 필요한 행을 수정하거나 선택에서 제외한 후 다시 검토하세요.')
    confirmation=hashlib.sha256((signature+review['signature']).encode()).hexdigest()[:20]
    agreed=st.checkbox('선택 품목의 이름·규격·포장수량과 중복 확인 결과를 확인했습니다.',key=prefix+'_confirm_'+confirmation)
    st.caption('병원품목ID는 자동 발급되며 OCS·HIRA 코드는 공란으로 등록됩니다.')
    if st.button(f'선택한 {len(selected):,}개 품목 등록',key=prefix+'_save',type='primary',disabled=bool(invalid) or not agreed):
        try:
            result=save_bulk_registration(selected,review['signature'],draft['batch_id'])
        except (ValueError,PermissionError) as exc:
            draft['review']=None;st.error(str(exc))
        except Exception:
            LOGGER.exception('Bulk registration response could not be confirmed')
            draft['pending_save']={'reviews':reviews,'current_rows':current}
            change_rows(current)
            bulk_registration_rerun()
        else:
            finish_save(result,current)
            bulk_registration_rerun()


def render_registration_body():
    must_master()
    registration_mode=st.radio('등록 방법',['개별 등록','여러 품목 등록'],horizontal=True,key='hm_registration_mode')
    if registration_mode=='여러 품목 등록':
        render_bulk_registration()
        return
    st.caption('심평원 공식정보 확인 → 병원 기존품목 비교 → 신규등록')
    st.caption('실제 OCS 프로그램은 수정하지 않으며 Hospital_Master에 신규 행을 추가합니다.')
    a,b=st.columns([1,1.6])
    manual=a.checkbox('심평원 코드 없는 품목 등록',key='reg_manual')
    direct=b.checkbox('심평원 코드 직접 조회 (색인에 없는 신규품목 포함)',key='reg_direct',disabled=manual)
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
    deps=canonical_departments(st.multiselect('주요 사용부서 (선택)', ['전부서']+sorted({r['부서명'] for r in departments()[1] if active(r.get('사용여부')) and r['부서명']!='전부서'}),key=key('deps'),help='전부서 선택 시 모든 부서의 사용품목에 표시됩니다.')) if '부서명' in headers else ''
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
        st.caption('현재 로그인한 MASTER 계정으로 저장합니다.')
        save=st.form_submit_button('신규 품목 저장',type='primary',use_container_width=True,disabled=duplicate_code)
    if save:
        try:
            if not agree: raise ValueError('중복 및 등록정보 확인에 체크하세요.')
            fields['재고기준단위']=infer_inventory_unit(fields['관리단위'],base,int(factor)) if fields['관리단위'] else base.strip()
            iid=save_registration(fields,selected,force=force,reason=reason,reviewed_signature=signature)
        except (ValueError,PermissionError) as exc: st.error(str(exc))
        except Exception: st.error('저장 또는 공식정보 조회 실패. 재시도 전에 등록 여부를 확인하세요.')
        else:
            st.session_state['hm_notice']=f'{iid} 신규 품목 등록 완료'
            for k in ('reg_selected','reg_hits','reg_total'):st.session_state.pop(k,None)
            st.rerun()




@st.dialog('품목 등록',width='large')
def new_item_popup():
    render_master_catalog(create_new=True)


def render_workspace(user):
    render_workspace_header(user)
    history_clicked=False
    notice=st.session_state.pop('hm_notice',None)
    if notice:st.toast(notice,icon='✅')
    master=can_view_purchase_price(user)
    deps=department_options(user)
    if not deps:st.warning('담당부서가 없습니다.');return
    identity=(user['사번'],master,st.session_state.get('hm_acting_dept') if user['사번']!=st.session_state.get('employee_id') else None)
    if st.session_state.get('hm_workspace_identity')!=identity:
        for k in ('hm_action','hm_scope','hm_dept','hm_query','hm_major','hm_middle','hm_active','hm_change_view'):st.session_state.pop(k,None)
        st.session_state['hm_workspace_identity']=identity
    actions=['품목상세','신청','승인','수령확인','재고조사'] if master else ['신청','수령확인','재고조사']
    with st.container(key='hm_toolbar'):
        a,b,c=st.columns([4.2,2.8,4.4] if master else [4,3,2],vertical_alignment='bottom',gap='small')
        action=a.radio('업무 선택',actions,horizontal=True,label_visibility='collapsed',key='hm_action')
        scope=b.radio('품목 범위',['전체 품목','담당부서 사용품목'],horizontal=True,label_visibility='collapsed',key='hm_scope')
        hira=change=new=False
        if master:
            with c:
                x,w=st.columns(2,gap='small');history_clicked=x.button('신청·처리 관리',key='hm_history_open',type='primary',use_container_width=True);new=w.button('＋ 품목 등록',type='primary',use_container_width=True)
        else:
            history_clicked=c.button('신청·처리 관리',key='hm_history_open',type='primary',use_container_width=True)
        a,b,c,d,e=st.columns([1.3,3,1.2,1.3,1],vertical_alignment='bottom',gap='small')
        names=(['전체'] if master else [])+list(deps)
        default='전체' if master else (st.session_state.get('hm_acting_dept') if user['사번']!=st.session_state.get('employee_id') else user.get('소속부서',''))
        if st.session_state.get('hm_dept') not in names:st.session_state['hm_dept']=default if default in names else names[0]
        dept=a.selectbox('업무부서',names,key='hm_dept')
        q=b.text_input('품목검색',placeholder='품명 · 규격 · 코드 · 구입처',key='hm_query')
        _,items=catalog()
        majors=['전체']+sorted({r.get('대분류','') for r in items if r.get('대분류')})
        major=c.selectbox('대분류',majors,key='hm_major')
        mids=['전체']+sorted({r.get('중분류','') for r in items if r.get('중분류') and (major=='전체' or r.get('대분류')==major)})
        if st.session_state.get('hm_middle') not in mids:st.session_state['hm_middle']='전체'
        middle=d.selectbox('중분류',mids,key='hm_middle')
        only=e.checkbox('사용품목만',value=not master,key='hm_active')
    if history_clicked:st.session_state['hm_change_view']=False
    if change:st.session_state['hm_change_view']=not st.session_state.get('hm_change_view',False)
    if hira or new:st.session_state['hm_change_view']=False
    if master and st.session_state.get('hm_change_view'):
        if st.button('통합 품목표로 돌아가기'):st.session_state['hm_change_view']=False;st.rerun()
        render_hira_changes();return
    pool=search_items(items,q,only_active=only if action not in ('승인','수령확인') else False,limit=1000000)
    if major!='전체':pool=[r for r in pool if r.get('대분류')==major]
    if middle!='전체':pool=[r for r in pool if r.get('중분류')==middle]
    if scope=='담당부서 사용품목' and action not in ('승인','수령확인'):
        _,dd=departments();target_names=set(deps) if dept=='전체' else {dept};groups={r['그룹명'] for r in dd if r['부서명'] in target_names and r.get('그룹명')}
        pool=[r for r in pool if item_used_in(r,target_names,groups)]
    if action in ('승인','수령확인'):
        render_requests(user,department_code=deps.get(dept),task=action,allowed_item_ids={r['병원품목ID'] for r in pool})
    else:
        st.caption(f'전체 {len(items):,}품목 · 검색 결과 {len(pool):,}품목 · 왼쪽 행 선택 시 업무 팝업')
        display_columns=list(catalog_display_columns(user))
        data=[]
        inventory_balances={}
        if action=='재고조사':
            allowed_codes=set(deps.values()) if dept=='전체' else {deps[dept]}
            inventory_balances=stock_totals([r for r in load_inventory()[1] if r['부서코드'] in allowed_codes],[r for r in load_requests()[1] if r['부서코드'] in allowed_codes],[r for r in movement_rows()[1] if r['부서코드'] in allowed_codes])
        pending=defaultdict(int)
        if action=='신청':
            for req in visible_request_history(user,department_code=deps.get(dept)):
                if req.get('처리상태')=='신청':pending[req.get('병원품목ID')]+=1
        for r in pool:
            rec=catalog_display_record(r,user)
            if action=='신청':rec['신청대기']=str(pending[r['병원품목ID']])+'건' if pending[r['병원품목ID']] else ''
            if action=='재고조사':rec['현재 보유량']=sum(v for (dc,iid),v in inventory_balances.items() if iid==r['병원품목ID'])
            data.append(rec)
        if action=='신청':display_columns.insert(1,'신청대기')
        if action=='재고조사':display_columns.insert(1,'현재 보유량')
        fp=hashlib.sha256(str((identity,action,dept,scope,q,major,middle,only,'table-v2',st.session_state.get('hm_grid_epoch',0),[r['병원품목ID'] for r in pool])).encode()).hexdigest()[:16]
        reopen_slot=st.container()
        table_config=catalog_display_config(user)
        if action=='신청':table_config['신청대기']=st.column_config.TextColumn('신청대기',width=70)
        if action=='재고조사':table_config['현재 보유량']=st.column_config.NumberColumn('현재 보유량',width=90,format='%d')
        ev=st.dataframe(pd.DataFrame(data,columns=display_columns),hide_index=True,use_container_width=True,height=620,row_height=32,on_select='rerun',selection_mode='single-row',key='hm_main_grid_'+fp,column_config=table_config)
        sel=ev.selection.rows
        opened=False
        if not (hira or new or change or history_clicked) and sel and sel[0]<len(pool):
            item=pool[sel[0]]; token=(fp,item['병원품목ID'])
            if st.session_state.get('hm_last_selection')!=token:
                st.session_state['hm_last_selection']=token
                opened=True
                if action=='품목상세':detail_popup(item)
                elif dept=='전체':st.warning('신청 또는 재고조사할 업무부서를 먼저 선택하세요.')
                elif action=='신청':request_popup(user,item,dept)
                elif action=='재고조사':stock_popup(user,item,dept)
        if not sel:st.session_state.pop('hm_last_selection',None)
        reopen= reopen_slot.button('선택 품목 다시 열기',key='hm_reopen',disabled=not bool(sel))
        if sel and sel[0]<len(pool) and not (hira or new or change or history_clicked) and reopen and not opened:
            item=pool[sel[0]]
            if action=='품목상세':detail_popup(item)
            elif dept=='전체':st.warning('업무부서를 선택하세요.')
            elif action=='신청':request_popup(user,item,dept)
            else:stock_popup(user,item,dept)
    if history_clicked:request_history_popup(user,dept)
    elif master and hira:st.session_state.pop('hm_hira_results',None);hira_popup()
    elif master and new:
        for k in ('reg_selected','reg_hits','reg_total','reg_query','reg_manual','reg_direct'):st.session_state.pop(k,None)
        st.session_state['reg_revision']=st.session_state.get('reg_revision',0)+1
        new_item_popup()


@st.dialog('직원·부서 관리',width='large')
def admin_popup(kind,record=None):
    must_master();r=record or {};employee=kind=='직원';sheet='Emp' if employee else 'Dept';idkey='사번' if employee else '부서코드'
    if employee:
        _,dd=departments();names=[x['부서명'] for x in dd if active(x['사용여부'])];names=list(dict.fromkeys(names+[r.get('소속부서','')]))
        with st.form('hm_employee_popup'):
            eid=st.text_input('사번',r.get('사번',''),disabled=bool(record));name=st.text_input('이름',r.get('이름',''))
            dept=st.selectbox('소속부서',names,index=names.index(r.get('소속부서','')) if r.get('소속부서','') in names else 0)
            prior=[x.strip() for x in r.get('관리부서','').split(',') if x.strip()];options=list(dict.fromkeys(['전체']+names+prior));managed=st.multiselect('관리부서',options,default=prior)
            role=st.selectbox('권한',['USER','MASTER'],index=int(r.get('권한')=='MASTER'));status=st.selectbox('사용여부',['Y','N'],index=int(not active(r.get('사용여부'))));save=st.form_submit_button('저장',type='primary')
        values={'사번':eid,'이름':name.strip(),'소속부서':dept,'관리부서':','.join(managed),'권한':role,'사용여부':status,'최종수정일':now()}
    else:
        with st.form('hm_dept_popup'):
            eid=st.text_input('부서코드',r.get('부서코드',''),disabled=bool(record));group=st.text_input('그룹명',r.get('그룹명',''));name=st.text_input('부서명',r.get('부서명',''));status=st.selectbox('사용여부',['Y','N'],index=int(not active(r.get('사용여부'))));save=st.form_submit_button('저장',type='primary')
        values={'부서코드':eid,'그룹명':group.strip(),'부서명':name.strip(),'사용여부':status}
    if save:
        try:
            must_master();h,rows=sheet_data(sheet);live=next((x for x in rows if x[idkey]==eid),None)
            if not re.fullmatch(r'\d{6}' if employee else r'D\d{3,5}',eid) or not name.strip():raise ValueError('코드 및 이름을 확인하세요.')
            if employee and not dept:raise ValueError('소속부서를 선택하세요.')
            if not employee and (not group.strip() or any(x['부서명']==name.strip() and x[idkey]!=eid for x in rows)):raise ValueError('그룹명 또는 중복 부서명을 확인하세요.')
            if employee and eid==st.session_state.employee_id and (role!='MASTER' or status=='N'):raise ValueError('본인 관리자 권한을 해제할 수 없습니다.')
            if record:
                if not live or any(live.get(k,'')!=r.get(k,'') for k in values if k!='최종수정일'):raise ValueError('다른 사용자가 변경했습니다. 다시 선택하세요.')
                set_fields(sheet,live,{k:v for k,v in values.items() if k!=idkey},h)
            else:
                if live:raise ValueError('중복 코드입니다.')
                if employee:values['변경필요']='Y'
                append_fields(sheet,values,h)
            dialog_done('저장 완료')
        except (ValueError,PermissionError) as exc:st.error(str(exc))
    if record:
        st.divider()
        confirm=st.checkbox('사용중지 확인 (기존 이력 보존)')
        if st.button('삭제 대신 사용중지',disabled=not confirm):
            try:
                must_master()
                if employee and r[idkey]==st.session_state.employee_id:raise ValueError('본인 계정은 중지할 수 없습니다.')
                h,rows=sheet_data(sheet);live=next(x for x in rows if x[idkey]==r[idkey]);set_fields(sheet,live,{'사용여부':'N',**({'최종수정일':now()} if employee else {})},h);dialog_done('사용중지 완료')
            except (ValueError,PermissionError) as exc:st.error(str(exc))
        if employee and active(r.get('사용여부')) and r['사번']!=st.session_state.employee_id:
            if st.button('임시 PIN 발급 / 초기화'):
                try:
                    must_master();h,rows=sheet_data('Emp');live=next(x for x in rows if x['사번']==r['사번']);pin=f'{secrets.randbelow(90000000)+10000000:08d}';digest,salt=make_pin(pin);set_fields('Emp',live,{'PIN해시':digest,'PIN솔트':salt,'변경필요':'Y','최종수정일':now()},h);st.warning('직원에게 직접 전달하세요.');st.code(pin)
                except (ValueError,PermissionError) as exc:st.error(str(exc))


def render_system_management():
    must_master();st.markdown('### 시스템관리')
    with st.expander('부서 담당자 변경 요청'):render_staff_admin()
    notice=st.session_state.pop('hm_notice',None)
    if notice:st.toast(notice,icon='✅')
    a,b,c=st.columns([5,1,1],vertical_alignment='bottom');q=a.text_input('직원·부서 통합검색');add_emp=b.button('직원 추가',use_container_width=True);add_dep=c.button('부서 추가',use_container_width=True)
    _,ee=employees();_,dd=departments();records=[]
    for r in ee:records.append(('직원',r,{'구분':'직원','코드':r['사번'],'이름 / 부서명':r['이름'],'소속 / 그룹':r['소속부서'],'관리부서':r['관리부서'],'권한':r['권한'],'사용여부':r['사용여부'],'PIN':'변경필요' if r.get('변경필요')=='Y' else ('발급완료' if r.get('PIN해시') else '미발급')}))
    for r in dd:records.append(('부서',r,{'구분':'부서','코드':r['부서코드'],'이름 / 부서명':r['부서명'],'소속 / 그룹':r['그룹명'],'관리부서':'','권한':'','사용여부':r['사용여부'],'PIN':''}))
    records=[x for x in records if all(t.casefold() in ' '.join(x[2].values()).casefold() for t in q.split())]
    st.caption(f'직원 {len(ee):,}명 · 부서 {len(dd):,}개 · 행 선택으로 수정/사용중지/PIN 관리')
    fp=hashlib.sha256(str((q,st.session_state.get('hm_grid_epoch',0),[(x[0],x[2]['코드']) for x in records])).encode()).hexdigest()[:12]
    reopen_slot=st.empty()
    ev=st.dataframe(pd.DataFrame([x[2] for x in records]),hide_index=True,use_container_width=True,height=650,on_select='rerun',selection_mode='single-row',key='hm_admin_'+fp)
    sel=ev.selection.rows
    if add_emp:admin_popup('직원')
    elif add_dep:admin_popup('부서')
    elif sel and sel[0]<len(records):
        kind,r,_=records[sel[0]];token=(fp,sel[0]);reopen=reopen_slot.button('선택 항목 다시 열기')
        if reopen or st.session_state.get('hm_admin_last')!=token:st.session_state['hm_admin_last']=token;admin_popup(kind,r)
    else:st.session_state.pop('hm_admin_last',None)

STAFF_HEADERS=['요청ID','요청일시','부서코드','요청자사번','구분','대상사번','대상이름','비고','상태','처리자사번','처리일시']


def render_staff_request(user):
    st.divider();st.subheader('부서 담당자 추가·변경 요청')
    deps=department_options(user)
    if not deps:return
    try:h,rows=load('Hospital_Staff_Request');require_columns(h,STAFF_HEADERS,'Hospital_Staff_Request')
    except (WorksheetNotFound,ValueError):st.info('Hospital_Staff_Request 시트 설정 후 이용 가능합니다.');return
    with st.form('staff_request'):
        a,b=st.columns(2);dept=a.selectbox('부서',list(deps));kind=b.selectbox('구분',['담당자 추가','담당자 변경','담당자 해제'])
        a,b=st.columns(2);eid=a.text_input('대상 사번',max_chars=6);name=b.text_input('대상 이름');memo=st.text_input('비고 (변경 전 담당자 및 사유 등)')
        go=st.form_submit_button('관리자에게 요청',type='primary')
    if go:
        try:
            principal=workflow_principal(user)
            if not principal or dept not in department_options(principal):raise PermissionError('부서 권한을 확인하세요.')
            if not re.fullmatch(r'\d{6}',eid) or not name.strip():raise ValueError('대상 사번 6자리와 이름을 입력하세요.')
            append_fields('Hospital_Staff_Request',{'요청ID':uuid.uuid4().hex,'요청일시':now(),'부서코드':deps[dept],'요청자사번':principal['사번'],'구분':kind,'대상사번':eid,'대상이름':name,'비고':delegated_memo(principal,memo,'담당자 요청'),'상태':'대기'},h)
            st.success('담당자 변경 요청을 저장했습니다.')
        except (ValueError,PermissionError) as exc:st.error(str(exc))
    visible=[r for r in rows if r['부서코드'] in deps.values()]
    if visible:st.dataframe(pd.DataFrame([{k:r.get(k,'') for k in ['요청일시','구분','대상사번','대상이름','비고','상태']} for r in visible]),hide_index=True,use_container_width=True)


def render_staff_admin():
    must_master()
    try:h,rows=load('Hospital_Staff_Request');require_columns(h,STAFF_HEADERS,'Hospital_Staff_Request')
    except (WorksheetNotFound,ValueError):st.info('담당자 요청 시트 설정 후 이용 가능합니다.');return
    pending=[r for r in rows if r['상태']=='대기']
    st.caption('직원·부서 통합관리에서 실제 권한을 설정한 후 요청을 처리완료로 표시하세요. 요청 자체는 권한을 변경하지 않습니다.')
    if not pending:st.info('대기 요청 없음');return
    st.dataframe(pd.DataFrame([{k:r.get(k,'') for k in STAFF_HEADERS if k!='요청ID'} for r in pending]),hide_index=True,use_container_width=True)
    opts={r['요청ID']:r for r in pending};rid=st.selectbox('처리 대상',list(opts),format_func=lambda k:opts[k]['대상이름']+' · '+opts[k]['구분'])
    decision=st.radio('결과',['처리완료','반려'],horizontal=True);confirm=st.checkbox('실제 직원 권한 및 처리 결과를 확인했습니다.')
    if st.button('요청 처리',disabled=not confirm):
        must_master();hh,rr=sheet_data('Hospital_Staff_Request');live=next((r for r in rr if r['요청ID']==rid and r['상태']=='대기'),None)
        if not live:st.warning('이미 처리된 요청입니다.');return
        set_fields('Hospital_Staff_Request',live,{'상태':decision,'처리자사번':st.session_state.employee_id,'처리일시':now()},hh);st.rerun()


def render_statistics(user):
    st.subheader('물품 통계')
    deps=department_options(user)
    if not deps:st.info('담당부서가 없습니다.');return
    a,b,c,d=st.columns(4)
    dept=a.selectbox('부서',['전체']+list(deps))
    mode=b.selectbox('기간',['이번 달','기간 지정'])
    grouping=d.selectbox('집계',['부서별','품목별 합계'])
    today=datetime.now(KST).date()
    dates=c.date_input('조회 기간',value=(today.replace(day=1),today)) if mode=='기간 지정' else (today.replace(day=1),today)
    if not isinstance(dates,(tuple,list)) or len(dates)!=2:return
    start,end=map(str,dates)
    allowed=set(deps.values()) if dept=='전체' else {deps[dept]}
    _,items=catalog();_,req=load_requests();_,stock=load_inventory();_,mov=movement_rows(required=True)
    req=[r for r in req if r['부서코드'] in allowed];stock=[r for r in stock if r['부서코드'] in allowed];mov=[r for r in mov if r['부서코드'] in allowed]
    balances=stock_totals(stock,req,mov);agg=defaultdict(lambda:[0,0,0,0])
    for r in req:
        k=(r['부서코드'],r['병원품목ID']);factor=posint(r.get('환산수량') or '1')
        if start<=date_only(r['신청일'])<=end:
            index=3 if r.get('처리상태')==REQUEST_CANCEL_STATUS else 0
            agg[k][index]+=posint(r['신청수량'])*factor
        if r['처리상태']=='수령완료' and start<=date_only(r.get('수령일',''))<=end:agg[k][1]+=posint(r.get('출고수량') or r['신청수량'])*factor
    for r in mov:
        if r['구분']=='사용' and start<=date_only(r['처리일시'])<=end:agg[(r['부서코드'],r['병원품목ID'])][2]-=int(r['변동수량'])
    lookup={r['병원품목ID']:r for r in items}; names={v:k for k,v in deps.items()};out=[]
    for k in sorted(set(agg)|set(balances)):
        item=lookup.get(k[1],{});x=agg[k]
        try:base=pack_details(item)[1]
        except ValueError:base=item.get('관리단위','')
        out.append({'부서':names.get(k[0],k[0]),'품목ID':k[1],'품명':item.get('관리품명',''),'규격':item.get('관리규격',''),'기준단위':base,'신청량':x[0],'취소량':x[3],'수령량':x[1],'사용량':x[2],'현재 보유량':balances.get(k,0)})
    st.caption('신청량은 취소 제외, 취소량은 조회 기간에 신청한 건 중 현재 취소된 수량입니다(취소일 기준 아님). 수령·사용량은 각 처리일, 보유량은 현재 기준입니다. 모든 수량은 재고기준단위로 환산합니다.')
    df=pd.DataFrame(out,columns=['부서','품목ID','품명','규격','기준단위','신청량','취소량','수령량','사용량','현재 보유량'])
    if grouping=='품목별 합계' and not df.empty:
        df=df.groupby(['품목ID','품명','규격','기준단위'],as_index=False)[['신청량','취소량','수령량','사용량','현재 보유량']].sum()
    st.dataframe(df,hide_index=True,use_container_width=True,height=560)
    st.download_button('통계 CSV 다운로드',df.to_csv(index=False).encode('utf-8-sig'),'material_statistics.csv','text/csv')


def main():
    render_style()
    try:
        emp_headers,users=employees()
        # Detect schema mismatch without making any data changes.
        for name,req in [('Hospital_Master',MASTER_REQUIRED),('Dept',DEPT_REQUIRED),('Hospital_Stock',STOCK_REQUIRED),
                         ('Hospital_Request',REQUEST_REQUIRED),('HIRA_Change',CHANGE_REQUIRED)]:
            hh,_=load(name);require_columns(hh,req,name)
    except Exception as exc:
        LOGGER.exception('HISMEDI initialization failed')
        st.error(f"Google Sheets 구조/연결 오류: {type(exc).__name__}.")
        st.caption(str(exc)[:250] if isinstance(exc,(ValueError,WorksheetNotFound)) else 'Streamlit 로그와 공유 권한을 확인하세요.')
        st.stop()
    if 'employee_id' not in st.session_state:
        initialize_master_if_needed(users,emp_headers)
        st.markdown('<div style="height:clamp(8px,2vh,24px)"></div>',unsafe_allow_html=True)
        with render_login_visual():
            st.markdown('<div class="hm-login-heading">HISMEDI 치료재료 관리</div>',unsafe_allow_html=True)
            st.markdown('<div class="hm-login-description"><span class="hm-login-label">직원 로그인</span><span class="hm-login-help">PIN 미발급 직원은 MASTER에게 요청하세요.</span></div>',unsafe_allow_html=True)
            with st.form('login'):
                eid=st.text_input('사번 (6자리)',max_chars=6)
                pin=st.text_input('PIN',type='password')
                ok=st.form_submit_button('로그인',type='primary',use_container_width=True)
        if ok:
            # Browser-session throttling; central account lockout is a later hardening task.
            locked_until=st.session_state.get('login_lock_until',0)
            if time.time()<locked_until:
                st.error('로그인 시도가 많아 15분 동안 잠겼습니다.');st.stop()
            user=next((r for r in users if r.get('사번')==eid and active(r.get('사용여부'))),None)
            if user and verify_pin(user,pin):
                st.session_state.login_failures=0
                st.session_state.employee_id=eid
                st.session_state.forced_change=user.get('변경필요','')=='Y'
                st.rerun()
            failures=st.session_state.get('login_failures',0)+1
            st.session_state.login_failures=failures
            if failures>=5:
                st.session_state.login_lock_until=time.time()+900
                st.session_state.login_failures=0
                st.error('로그인 실패 5회: 15분 동안 잠겼습니다.')
            else: st.error('사번 또는 PIN을 확인하세요.')
        st.stop()
    user=next((r for r in users if r['사번']==st.session_state.employee_id and active(r.get('사용여부'))),None)
    if not user or user.get('권한','').upper() not in ('MASTER','USER'):
        st.session_state.clear();st.rerun()
    if st.session_state.get('forced_change'):
        render_header('임시 PIN 변경')
        st.warning('임시 PIN을 변경해야 이용할 수 있습니다.')
        render_personal(user)
        st.stop()
    real_master=user.get('권한','').upper()=='MASTER'
    st.session_state.pop('preview_user',None)
    display_user=user
    menu=['물품관리','통계','심평원 조회','내 정보']
    delegated=real_master and bool(st.session_state.get('hm_user_mode'))
    if real_master and not delegated:menu.insert(1,'시스템관리');menu.insert(-1,'상한가 변경관리')
    with st.sidebar:
        if BUILDING_FILE.is_file():
            left,col,right=st.columns([.7,1,.7])
            with col:st.image(str(BUILDING_FILE),use_container_width=True)
        identity_slot=st.empty()
        if st.session_state.get('nav') not in menu:st.session_state.nav=menu[0]
        def nav_button(label):
            key='hm_nav_selected_' if st.session_state.nav==label else 'hm_nav_normal_'
            with st.container(key=key+label):
                if st.button(label,key='left_menu_'+label,use_container_width=True):
                    st.session_state.nav=label;st.rerun()
        for label in menu:
            if label!='내 정보':nav_button(label)
        with st.container(key='hm_nav_normal_sync'):
            if st.button('데이터 동기화',use_container_width=True):refresh();st.rerun()
        st.divider()
        a,b=st.columns(2,gap='small')
        with a:nav_button('내 정보')
        with b:
            if st.button('로그아웃',use_container_width=True):st.session_state.clear();st.rerun()
        if real_master:
            def switch_user_mode():
                st.session_state['nav']='물품관리'
                for k in ('hm_acting_user','hm_acting_user_pick','hm_acting_dept','hm_acting_previous_dept','hm_workspace_identity','hm_last_selection','cart'):
                    st.session_state.pop(k,None)
            st.toggle('USER 업무 화면',key='hm_user_mode',on_change=switch_user_mode)
            if st.session_state.get('hm_user_mode'):
                candidates=[r for r in users if r.get('권한','').upper()=='USER' and active(r.get('사용여부'))]
                _, dd=departments()
                by_dept={d['부서명']:[r for r in candidates if d['부서명'] in department_options(r)] for d in dd if active(d.get('사용여부'))}
                by_dept={k:v for k,v in by_dept.items() if v}
                if by_dept:
                    if st.session_state.get('hm_acting_dept') not in by_dept:
                        st.session_state.pop('hm_acting_dept',None)
                    dept=st.selectbox('부서',list(by_dept),key='hm_acting_dept')
                    options={r['사번']:r for r in sorted(by_dept[dept],key=lambda r:(r.get('이름',''),r['사번']))}
                    if st.session_state.get('hm_acting_previous_dept')!=dept:
                        st.session_state.pop('hm_acting_user',None)
                        st.session_state.pop('hm_acting_user_pick',None)
                        st.session_state['hm_acting_previous_dept']=dept
                    if st.session_state.get('hm_acting_user') not in options:
                        st.session_state.pop('hm_acting_user',None)
                    if len(options)==1:
                        eid=next(iter(options))
                        st.session_state['hm_acting_user']=eid
                        st.markdown('**이름:** '+escape(options[eid]['이름']))
                    else:
                        if st.session_state.get('hm_acting_user_pick') not in options:
                            st.session_state.pop('hm_acting_user_pick',None)
                        eid=st.selectbox('이름',list(options),format_func=lambda x:options[x]['소속부서']+' · '+options[x]['이름'],index=None,placeholder='담당 직원 선택',key='hm_acting_user_pick')
                        st.session_state['hm_acting_user']=eid
                    if eid in options:
                        display_user=options[eid]
                else:
                    st.session_state.pop('hm_acting_user',None)
                    st.session_state.pop('hm_acting_previous_dept',None)
                    st.warning('선택 가능한 USER가 없습니다.')
            else:
                st.session_state.pop('hm_acting_user',None)
                st.session_state.pop('hm_acting_dept',None)
                st.session_state.pop('hm_acting_previous_dept',None)
            if not delegated:render_sidebar_hira()
        if delegated and display_user['사번']==user['사번']:
            identity_slot.caption('USER · 담당 직원 선택 필요')
        else:
            shown_dept=st.session_state.get('hm_acting_dept') if delegated else display_user['소속부서']
            identity_slot.caption(f"{shown_dept} · {display_user['이름']} · {display_user['권한']}")
    choice=st.session_state.nav
    if choice not in menu:
        st.session_state.nav='물품관리';st.rerun()
    try:
        if choice in ('물품관리','통계','내 정보') and delegated and display_user['사번']==user['사번']:
            st.info('USER 업무 화면에서 사용할 부서와 직원을 선택하세요.')
        elif choice=='물품관리':render_workspace(display_user)
        elif choice=='시스템관리' and real_master and not delegated:render_system_management()
        elif choice=='내 정보':
            if delegated:
                st.subheader('내 정보')
                st.write(f"**이름:** {display_user['이름']}　　**부서:** {display_user['소속부서']}　　**권한:** USER")
                st.info('PIN 변경은 해당 직원 본인 로그인에서만 가능합니다.')
                render_staff_request(display_user)
            else:render_personal(user)
        elif choice=='통계':render_statistics(display_user)
        elif choice=='심평원 조회':
            st.subheader('심평원 조회')
            if st.button('심평원 검색 열기',type='primary'):hira_popup()
        elif choice=='상한가 변경관리' and real_master and not delegated:render_hira_changes()
    except (ValueError,PermissionError) as exc:st.error(str(exc))
    except Exception as exc:
        LOGGER.exception('HISMEDI workflow error')
        st.error(f'업무 처리 오류: {type(exc).__name__}. Streamlit 로그를 확인하세요.')
    st.caption('HISMEDI · 치료재료 관리 | PC 전용 · Hospital_Master 통합')

if __name__=='__main__':main()
