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


def selection_table(items, key):
    if not items:
        st.info('검색된 품목이 없습니다.')
        return None
    fields = ['병원품목ID','관리품명','관리규격','관리단위','대분류','중분류','OCS_수가코드','Hira_코드']
    frame = pd.DataFrame([{f:r.get(f,'') for f in fields} for r in items])
    index = hm_pick_table(frame, key)
    return items[index] if index is not None else None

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
    .block-container {max-width: 1760px; padding-top: 2.8rem!important; padding-bottom: .7rem;}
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
        width:100%!important;min-height:36px!important;
        font-size:14px!important;font-weight:750!important;
        line-height:1.35!important;white-space:normal!important;
        word-break:keep-all!important;padding:7px 10px!important;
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
        font-size:14px!important;font-weight:750!important;color:inherit!important;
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
        .block-container {padding-left:1.1rem;padding-right:1.1rem;padding-top:2.8rem!important;}
        .hm-login-photo img {max-height:42vh;}
    }
    .hm-head-title {font-size:1.45rem;font-weight:730;line-height:1.3;letter-spacing:-.035em;}
    .hm-head-note {font-size:.87rem;color:gray;margin-top:.25rem;}
    .hm-caption {font-size:.85rem;color:gray;}
    /* Unified action bar: clearly readable without opening new pages. */
    [data-testid="stRadio"]:has([aria-label="업무 선택"]) [role="radiogroup"]{gap:5px!important;}
    [data-testid="stRadio"]:has([aria-label="업무 선택"]) [role="radiogroup"] label{padding:6px 10px!important;min-height:34px!important;}
    [class*="st-key-hm_toolbar"] [role="radiogroup"] {gap:4px!important;flex-wrap:nowrap!important;}
    [class*="st-key-hm_toolbar"] [role="radiogroup"] label {padding:5px 8px!important;white-space:nowrap!important;}
    [class*="st-key-hm_toolbar"] button {min-height:38px!important;}
    
    [data-testid="stMain"] [data-testid="stVerticalBlock"] {gap:.55rem;}
    [data-testid="stMain"] h3 {margin:0!important;padding-top:.2rem!important;}
    .hm-stat-value {font-size:1.25rem!important;}
    .hm-stat-label {font-size:.8rem!important;margin-bottom:1px!important;}
    [data-testid="stMain"] [data-testid="stCaptionContainer"] {margin:0!important;}
    [data-testid="stMain"] [data-testid="stButtonGroup"] {margin:0!important;}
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


def render_department_admin(*, query='', create_new=False):
    must_master()
    if not _admin_gate():
        return
    _, rows = departments()
    fields = list(DEPT_REQUIRED)
    displayed = ([{field: ('Y' if field == '사용여부' else '') for field in fields} for _ in range(5)]
                 if create_new else [r for r in rows if all(token.casefold() in ' '.join(safe_str(r.get(f)) for f in fields).casefold() for token in query.split())])
    key = 'hm_simple_dept_' + hashlib.sha256(str((create_new, query, st.session_state.get('employee_id'))).encode()).hexdigest()[:12]
    snapshots, grid_key = _admin_frozen_rows(key, displayed)
    if not snapshots:
        st.info('검색된 부서가 없습니다.'); return
    st.caption('빈 행은 저장하지 않습니다. 새 부서코드는 D001 형식입니다.' if create_new else '셀을 수정하고 저장하세요. 사용여부 N은 기존 이력을 보존합니다.')
    with st.form(key):
        edited = st.data_editor(pd.DataFrame([{field: safe_str(row.get(field)) for field in fields} for row in snapshots]),
            hide_index=True, use_container_width=True, num_rows='fixed', height=hm_grid_height(len(snapshots)), row_height=32,
            disabled=[] if create_new else ['부서코드'], key=grid_key,
            column_config={'부서코드': st.column_config.TextColumn('부서코드', width=100),
                           '그룹명': st.column_config.TextColumn('그룹명', width=180),
                           '부서명': st.column_config.TextColumn('부서명', width=260),
                           '사용여부': st.column_config.SelectboxColumn('사용여부', options=['Y', 'N'], width=85)})
        submitted = st.form_submit_button('부서 등록' if create_new else '변경 저장', type='primary')
    if submitted:
        try:
            count = save_admin_table('부서', snapshots, edited.to_dict('records'), create_new=create_new)
            if count:
                _admin_save_notice(f'부서 {count}건을 저장했습니다.')
            else:
                st.info('변경된 내용이 없습니다.')
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
        except Exception:
            LOGGER.exception('Department table save failed')
            st.error('저장 응답을 확인하지 못했습니다. 다음 화면에서 저장 결과를 확인해 주세요.')


def render_employee_admin(*, query='', create_new=False):
    must_master()
    if not _admin_gate():
        return
    _, rows = employees()
    _, department_rows = departments()
    fields = ['사번', '이름', '소속부서', '관리부서', '권한', '사용여부']
    names = [r['부서명'] for r in department_rows if active(r.get('사용여부'))]
    displayed = ([{field: ('USER' if field == '권한' else 'Y' if field == '사용여부' else '') for field in fields} for _ in range(5)]
                 if create_new else [r for r in rows if all(token.casefold() in ' '.join(safe_str(r.get(f)) for f in fields).casefold() for token in query.split())])
    key = 'hm_simple_emp_' + hashlib.sha256(str((create_new, query, st.session_state.get('employee_id'))).encode()).hexdigest()[:12]
    snapshots, grid_key = _admin_frozen_rows(key, displayed)
    if not snapshots:
        st.info('검색된 직원이 없습니다.'); return
    options = list(dict.fromkeys(names + [safe_str(row.get('소속부서')) for row in snapshots if safe_str(row.get('소속부서'))]))
    show = fields if create_new else fields + ['PIN 상태']
    output = [{**{field: safe_str(row.get(field)) for field in fields},
               **({} if create_new else {'PIN 상태': '미발급' if not row.get('PIN해시') else '변경필요' if row.get('변경필요') == 'Y' else '발급완료'})}
              for row in snapshots]
    st.caption('사번은 숫자 6자리입니다. 빈 행은 저장하지 않습니다.' if create_new else '관리부서는 쉼표로 구분합니다. 사용여부 N으로 계정을 중지할 수 있습니다.')
    with st.form(key):
        edited = st.data_editor(pd.DataFrame(output, columns=show), hide_index=True, use_container_width=True,
            num_rows='fixed', height=hm_grid_height(len(snapshots)), row_height=32, key=grid_key,
            disabled=[] if create_new else ['사번', 'PIN 상태'],
            column_config={'사번': st.column_config.TextColumn('사번', width=100),
                           '이름': st.column_config.TextColumn('이름', width=120),
                           '소속부서': st.column_config.SelectboxColumn('소속부서', options=options, width=150),
                           '관리부서': st.column_config.TextColumn('관리부서', width=250, help='여러 부서는 쉼표로 구분합니다. 전체 권한은 전체로 입력합니다.'),
                           '권한': st.column_config.SelectboxColumn('권한', options=['USER', 'MASTER'], width=100),
                           '사용여부': st.column_config.SelectboxColumn('사용여부', options=['Y', 'N'], width=85),
                           'PIN 상태': st.column_config.TextColumn('PIN 상태', width=100)})
        submitted = st.form_submit_button('직원 등록' if create_new else '변경 저장', type='primary')
    if submitted:
        try:
            count = save_admin_table('직원', snapshots, edited.to_dict('records'), create_new=create_new)
            if count:
                _admin_save_notice(f'직원 {count}건을 저장했습니다.' + (' PIN 발급에서 임시 PIN을 발급하세요.' if create_new else ''))
            else:
                st.info('변경된 내용이 없습니다.')
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
        except Exception:
            LOGGER.exception('Employee table save failed')
            st.error('저장 응답을 확인하지 못했습니다. 다음 화면에서 저장 결과를 확인해 주세요.')


def render_catalog(user, *, embedded=False):
    if not embedded:
        st.subheader('품목조회')
    headers, items = catalog()
    query = st.text_input('품목검색', key='unified_catalog_query')
    render_catalog_grid(user, search_items(items, query, only_active=False, limit=1000000), headers=headers)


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
    user = workflow_principal({'사번': st.session_state.get('employee_id'), '권한':'MASTER'})
    render_catalog_grid(user, [selected], prefix='hm_item_cells_'+safe_str(selected.get('병원품목ID')), headers=headers)


def render_master_catalog(preselected=None, *, create_new=False):
    must_master()
    if create_new:
        render_registration_body()
        return
    user = workflow_principal({'사번': st.session_state.get('employee_id'), '권한':'MASTER'})
    headers, items = catalog()
    if preselected is not None:
        items = [r for r in items if r.get('병원품목ID') == preselected.get('병원품목ID')]
    else:
        query = st.text_input('품목검색', key='hm_master_search', placeholder='품명 · 규격 · 코드 · 구입처')
        items = search_items(items, query, only_active=False, limit=1000000)
    render_catalog_grid(user, items, prefix='hm_master_catalog_cells', headers=headers)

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



def render_request_new(user, preselected=None, selected_department=None):
    deps = request_cancel_departments(user)
    if not deps:
        st.info('신청할 수 있는 부서가 없습니다.')
        return
    dept = selected_department if selected_department in deps else st.selectbox('신청부서', list(deps), key='hm_request_new_dept')
    items = [preselected] if preselected is not None else catalog()[1]
    render_request_table(user, items, dept, deps[dept], prefix='hm_request_new')


def render_requests(user, filter_item_id=None, department_code=None, task=None, allowed_item_ids=None, *, context='main', compact=False):
    if _request_table_ui_gate(user):
        return
    filters = {'처리 대기': ('신청', '승인', '출고'), '신청대기': ('신청',), '수령대기': ('승인', '출고'),
               '수령완료': ('수령완료',), '취소완료': (REQUEST_CANCEL_STATUS,), '반려': ('반려',), '전체 이력': None}
    if task in ('승인', '수령확인'):
        chosen = '신청대기' if task == '승인' else '수령대기'
    else:
        chosen = st.selectbox('처리상태', list(filters), key='hm_request_status_' + context,
                              label_visibility='collapsed')
    rows = visible_request_history(user, item_id=filter_item_id, department_code=department_code)
    if allowed_item_ids is not None:
        item_set = set(allowed_item_ids)
        rows = [row for row in rows if row.get('병원품목ID') in item_set]
    if filters[chosen] is not None:
        rows = [row for row in rows if row.get('처리상태') in filters[chosen]]
    # Current cached rows are only used when the scope is first opened; the form
    # reuses that immutable snapshot even if another user writes before submit.
    scope = (department_code, filter_item_id, chosen,
             sorted(allowed_item_ids) if allowed_item_ids is not None else None)
    _render_request_processing_grid(user, rows, scope, context=context)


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
    if not _admin_gate():
        return
    view = hm_view('변경관리 보기', ['변경 승인', '수동 점검', '처리 내역'], key='hm_simple_hira_view')
    if view == '수동 점검':
        render_hira_scan()
        return
    headers, changes = load('HIRA_Change')
    require_columns(headers, CHANGE_REQUIRED, 'HIRA_Change')
    _, items = catalog()
    by_id = {r['병원품목ID']: r for r in items}
    visible = sorted([r for r in changes if (r.get('상태') == '대기') == (view == '변경 승인')], key=lambda r: r.get('발견일시', ''), reverse=True)
    key = 'hm_simple_hira_' + ('pending' if view == '변경 승인' else 'history')
    snapshots, grid_key = _admin_frozen_rows(key, visible)
    if not snapshots:
        st.info('승인 대기 중인 변경이 없습니다.' if view == '변경 승인' else '처리한 변경이 없습니다.')
        return
    fields = ['처리', '품명', '규격', '기존 상한가', '신규 상한가', '적용일', '고시번호', 'HIRA 코드', '변경항목', '비고'] if view == '변경 승인' else ['상태', '품명', '규격', '기존 상한가', '신규 상한가', '적용일', '승인자', '승인일시', '고시번호', 'HIRA 코드', '변경항목', '비고']
    records = []
    for row in snapshots:
        item = by_id.get(row.get('병원품목ID'), {})
        records.append({'처리': '유지', '상태': row.get('상태', ''), '품명': item.get('관리품명', row.get('병원품목ID', '')),
                        '규격': item.get('관리규격', ''), '기존 상한가': catalog_amount(row.get('기존값')),
                        '신규 상한가': catalog_amount(row.get('신규값')), '적용일': hira_normalized_date(row.get('적용일자')),
                        '고시번호': row.get('고시번호', ''), 'HIRA 코드': row.get('Hira_코드', ''), '비고': row.get('비고', ''),
                        '승인자': row.get('승인자', ''), '승인일시': row.get('승인일시', ''),
                        '변경항목': master_item_field_label(normalize_hira_change_field(row.get('변경항목')))})
    config = {'품명': st.column_config.TextColumn('품명', width=300), '규격': st.column_config.TextColumn('규격', width=130),
              '처리': st.column_config.SelectboxColumn('처리', options=['유지', '승인', '반려'], width=90),
              '비고': st.column_config.TextColumn('비고', width=180)}
    if view == '처리 내역':
        frame = pd.DataFrame(records, columns=fields)
        st.dataframe(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(records)), row_height=32, column_config=config)
        st.download_button('내역 CSV', frame.to_csv(index=False).encode('utf-8-sig'), 'hira_change_history.csv', 'text/csv', key='hm_simple_hira_history_csv')
        return
    st.caption('처리 열에서 승인 또는 반려를 고른 뒤 저장하세요. 상한가와 적용일을 병원 품목정보에 반영합니다.')
    with st.form(key):
        edited = st.data_editor(pd.DataFrame(records, columns=fields), hide_index=True, use_container_width=True,
            height=hm_grid_height(len(records)), row_height=32, num_rows='fixed', key=grid_key,
            disabled=[field for field in fields if field != '처리'], column_config=config)
        submitted = st.form_submit_button('변경 저장', type='primary')
    if submitted:
        try:
            count = save_hira_decisions(snapshots, edited.to_dict('records'))
            if count:
                _admin_save_notice(f'상한가 변경 {count}건을 처리했습니다.')
            else:
                st.info('처리 열에서 승인 또는 반려를 선택해 주세요.')
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
        except Exception:
            LOGGER.exception('HIRA change table save failed')
            st.error('저장 응답을 확인하지 못했습니다. 저장 결과를 먼저 확인해 주세요.')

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
    if _request_table_ui_gate(user):
        return
    permitted = request_cancel_departments(user)
    candidates = [row for row in rows if request_cancel_allowed(row, user, departments_map=permitted)]
    _render_request_processing_grid(user, candidates, ('cancel', sorted(r['신청ID'] for r in candidates)),
                                    context=context + '_cancel', cancel_only=True)


def request_history_popup(user, current_dept=None):
    """Compatibility entry point; the request table now stays on the page."""
    deps = request_cancel_departments(user)
    if not deps:
        st.info('담당부서가 없습니다.')
        return
    department_name = current_dept
    if department_name not in deps:
        department_name = st.selectbox('업무부서', ['전체'] + list(deps), key='hm_request_inline_dept')
    render_requests(user, department_code=deps.get(department_name), context='history')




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


def request_popup(user, item, dept):
    render_request_popup_body(user, item, dept)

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


def render_request_popup_body(user, item, dept, *, context='main'):
    render_request_table(user, [item], dept, request_cancel_departments(user).get(dept), prefix='hm_request_single_' + context)




def detail_popup(item):
    """Legacy entry point now renders inside the page."""
    render_master_item_editor(item)


def hira_popup():
    """Inline HIRA search: one result grid, no dialog and no row checkboxes."""
    modes = ['품명','수입(판매)업소','심평원 코드']
    with st.form('hm_hira_search_form', border=False):
        a,b,c,d = st.columns([1.2,3,0.7,0.8], vertical_alignment='bottom')
        mode = a.selectbox('검색 기준', modes, key='hm_hira_search_mode')
        query = b.text_input('검색어', placeholder='품명 또는 코드', key='hm_hira_search_query')
        page = c.number_input('페이지',1,100,1)
        go = d.form_submit_button('검색',type='primary', use_container_width=True)
    if go:
        st.session_state.pop('hm_hira_official',None)
        try:
            rows,total,more = official_search(query,mode,int(page)) if mode=='심평원 코드' else local_hira_search(query,mode,int(page))
            st.session_state['hm_hira_results'] = (rows,total,more)
        except Exception as exc:
            st.session_state.pop('hm_hira_results',None)
            st.error(str(exc)[:180])
    official = st.session_state.get('hm_hira_official')
    if official:
        a,b = st.columns([5,1])
        a.caption('최신 공식정보 · '+safe_str(official.get('code')))
        if b.button('검색결과로', key='hm_hira_back', use_container_width=True):
            st.session_state.pop('hm_hira_official',None)
            st.session_state['hm_hira_grid_epoch'] = st.session_state.get('hm_hira_grid_epoch',0)+1
            st.rerun()
        frame = hira_result_frame(official['rows'])
        st.dataframe(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(frame)), row_height=32)
        return
    rows,total,more = st.session_state.get('hm_hira_results', ([],None,False))
    if rows:
        st.caption(f'{total if total is not None else len(rows):,}건 · 품목 셀을 클릭하면 최신 공식정보로 전환합니다.'+(' · 다음 페이지 있음' if more else ''))
        key = 'hm_hira_cells_'+hashlib.sha256(repr((rows,st.session_state.get('hm_hira_grid_epoch',0))).encode()).hexdigest()[:14]
        index = hm_pick_table(hira_result_frame(rows), key)
        if index is not None:
            try:
                code = rows[index]['mcatCd']
                st.session_state['hm_hira_official'] = {'code':code, 'rows':official_lookup(code)}
                st.rerun()
            except Exception as exc:
                st.error(str(exc)[:180])
    elif go:
        st.info('검색 결과가 없습니다.')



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
    with st.form('reg_search', border=False):
        a,b = st.columns([5,1], vertical_alignment='bottom')
        query = a.text_input('심평원 코드' if direct else '심평원 품목 검색', placeholder='코드 입력' if direct else '품명 · 규격 · 코드 · 업체명', key='reg_query')
        go = b.form_submit_button('검색', type='primary', use_container_width=True)
    if go:
        st.session_state.pop('reg_selected', None)
        st.session_state['reg_hits'] = []
        st.session_state['reg_search_epoch'] = st.session_state.get('reg_search_epoch',0)+1
        try:
            if len(query.strip()) < 2:
                raise ValueError('검색어는 2글자 이상 입력하세요.')
            if direct:
                code = query.strip().upper()
                if not re.fullmatch(r'[A-Z0-9-]{4,30}', code):
                    raise ValueError('심평원 코드 형식을 확인하세요.')
                today = datetime.now(KST).date().isoformat()
                hits = [r for r in official_lookup(code) if safe_str(r.get('mcatCd')).upper() == code and
                        (not r.get('adtStaDd') or hira_normalized_date(r.get('adtStaDd')) <= today) and
                        (not r.get('adtEndDd') or hira_normalized_date(r.get('adtEndDd')) >= today)]
            else:
                data,index = load_catalog(str(CSV), CSV.stat().st_mtime_ns)
                hits = search(data,index,query.strip()).to_dict('records')
            st.session_state['reg_hits'] = hits[:100]
            st.session_state['reg_total'] = len(hits)
        except Exception as exc:
            st.error(str(exc)[:200])
    hits = st.session_state.get('reg_hits', [])
    if not hits:
        if go:
            st.info('검색 결과가 없습니다.')
        return
    st.caption(f"{st.session_state.get('reg_total',len(hits)):,}건 · 등록할 품목의 셀을 클릭하세요.")
    pick_identity = (hits, st.session_state.get('reg_revision',0), st.session_state.get('reg_search_epoch',0))
    index = hm_pick_table(hira_result_frame(hits), 'reg_hit_cells_'+hashlib.sha256(repr(pick_identity).encode()).hexdigest()[:12])
    if index is not None:
        try:
            chosen = verified_index_selection(hits[index], official_lookup(hits[index]['mcatCd']))
            st.session_state['reg_selected'] = chosen
            st.session_state['reg_revision'] = st.session_state.get('reg_revision',0)+1
            st.rerun()
        except Exception as exc:
            st.error('현행 공식정보를 확인하지 못했습니다. '+str(exc)[:140])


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
    _bulk_require_master()
    prefix = 'hm_bulk_'+safe_str(st.session_state.get('employee_id'))
    draft = st.session_state.setdefault(prefix, {'rows':[], 'epoch':0, 'batch_id':uuid.uuid4().hex, 'saved':[]})
    if draft.pop('error', ''):
        st.error(draft.pop('error_detail', '등록정보를 확인해 주세요.'))
    fields = list(BULK_ITEM_COLUMNS.values())+['재고기준단위']
    pending = draft.get('pending_save')
    if pending:
        st.warning('등록 결과를 확인 중입니다. 같은 품목이 다시 등록되지 않도록 먼저 저장 결과를 조회하세요.')
        if st.button('저장 결과 조회', key=prefix+'_reconcile', type='primary'):
            try:
                result = bulk_registration_result(pending['reviews'], draft['batch_id'])
                if result:
                    done = {r['row_id'] for r in result}
                    draft['rows'] = [r for r in pending['current_rows'] if r['_bulk_id'] not in done]
                    draft['batch_id'] = uuid.uuid4().hex
                    draft['epoch'] += 1
                    draft.pop('pending_save', None)
                    refresh()
                    st.session_state['hm_notice'] = f'{len(result):,}품목 등록 완료'
                    st.rerun()
                else:
                    # A same-token retry can only append once; it rechecks the
                    # immutable row markers on the server under the catalog lock.
                    draft['rows'] = pending['current_rows']
                    draft.pop('pending_save', None)
                    draft['epoch'] += 1
                    st.info('저장된 행이 없습니다. 입력표에서 같은 작업으로 다시 등록할 수 있습니다.')
                    st.rerun()
            except Exception as exc:
                st.error(str(exc)[:220])
        return
    if not draft['rows']:
        st.caption('구글시트의 품명부터 비고까지 9개 열을 복사하세요. OCS·HIRA 코드가 없는 품목만 등록합니다.')
        with st.form(prefix+'_paste_form', border=False):
            pasted = st.text_area('표 붙여넣기', height=130, max_chars=500000, key=prefix+'_paste',
                                  placeholder='관리품명 → 관리규격 → 관리단위 → 단위당 수량 → 대분류 → 중분류 → 업체 제품명 → 주요 사용부서 → 비고')
            load_requested = st.form_submit_button('품목 불러오기', type='primary')
        if load_requested:
            try:
                parsed = parse_bulk_item_text(pasted)
                if not parsed:
                    raise ValueError('불러올 품목이 없습니다. 실제 품목 행을 복사해 주세요.')
                draft['rows'] = [{**r, '_action':'등록'} for r in parsed]
                draft['batch_id'] = uuid.uuid4().hex
                draft['epoch'] += 1
                st.session_state['hm_notice'] = f'{len(parsed):,}품목을 불러왔습니다.'
                st.rerun()
            except ValueError as exc:
                st.error(str(exc))
        return
    _, master_rows = catalog()
    _, dept_rows = departments()
    rows = draft['rows']
    reviews = review_bulk_items([r for r in rows if r.get('_action','등록') == '등록'], master_rows, dept_rows)
    review_by = {r['row_id']:r for r in reviews}
    display = []
    for row in rows:
        review = review_by.get(row['_bulk_id'], {})
        status = ' / '.join(review.get('errors',[])+review.get('warnings',[])) or '등록 가능'
        display.append({'처리':row.get('_action','등록'), **{f:safe_str(row.get(f)) for f in fields}, '확인사항':status})
    frame = pd.DataFrame(display)
    config = {'처리':st.column_config.SelectboxColumn('처리', options=['등록','보류','복제','제외'], width=85),
              '확인사항':st.column_config.TextColumn('확인사항', width=300)}
    labels = {v:k for k,v in BULK_ITEM_COLUMNS.items()}
    for field in fields:
        config[field] = st.column_config.TextColumn(labels.get(field,field), width=290 if field=='관리품명' else 220 if field=='비고' else 110)
    st.caption(f'{len(rows):,}품목 · 셀에서 수정 후 등록 · 보류·복제·제외는 처리 칸에서 지정')
    with st.form(prefix+'_edit_form_'+str(draft['epoch']), border=False):
        edited = st.data_editor(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(frame)),
                                row_height=32, num_rows='fixed', disabled=['확인사항'], column_config=config,
                                key=prefix+'_editor_'+str(draft['epoch']))
        a,b,c,_ = st.columns([1.2,1.3,1.1,4])
        save = a.form_submit_button('품목 등록', type='primary', use_container_width=True)
        apply_rows = b.form_submit_button('행 편집 적용', use_container_width=True)
        replace = c.form_submit_button('다시 붙여넣기', use_container_width=True)
        with st.expander('빈칸 일괄 채우기'):
            a,b,c = st.columns(3)
            fill_dept = a.selectbox('사용부서', ['적용 안 함','전부서']+sorted({r['부서명'] for r in dept_rows if active(r.get('사용여부')) and r['부서명']!='전부서'}), key=prefix+'_fill_dept')
            fill_major = b.text_input('대분류', key=prefix+'_fill_major')
            fill_middle = c.text_input('중분류', key=prefix+'_fill_middle')
            fill = st.form_submit_button('빈칸에 적용')
    if replace:
        draft['rows'] = []
        draft['epoch'] += 1
        st.rerun()
    if not (save or apply_rows or fill):
        return
    current = []
    for original, value in zip(rows, edited.to_dict('records')):
        row = {**original, **{f:hm_cell_text(value.get(f)) for f in fields}, '_action':hm_cell_text(value.get('처리')) or '등록'}
        if row['_action'] not in ('등록','보류','복제','제외'):
            st.error('처리 값을 확인하세요.')
            return
        if row['_action'] == '제외':
            continue
        if fill and row['_action'] != '보류':
            for f,v in [('부서명', '' if fill_dept=='적용 안 함' else fill_dept), ('대분류',fill_major)]:
                if not safe_str(row.get(f)) and safe_str(v):
                    row[f] = safe_str(v)
            if not row.get('중분류') and fill_middle and fill_major and row.get('대분류') == fill_major:
                row['중분류'] = fill_middle.strip()
        if row['_action'] == '복제':
            row['_action'] = '등록'
            current.append(row)
            current.append({**row, '_bulk_id':uuid.uuid4().hex})
        else:
            current.append(row)
    if len(current) > BULK_ITEM_MAX_ROWS:
        st.error('최대 500행까지 입력할 수 있습니다.')
        return
    draft['rows'] = current
    # Every submitted table is now a fresh baseline. Edited-row indexes from the
    # old widget must never be reapplied after clone/remove or a validation error.
    draft['epoch'] += 1
    if not save:
        st.rerun()
    selected = [r for r in current if r.get('_action') == '등록']
    try:
        if not selected:
            raise ValueError('등록할 행이 없습니다. 처리 칸을 등록으로 지정하세요.')
        _, fresh_items = registration_rows('Hospital_Master')
        _, fresh_depts = sheet_data('Dept')
        reviews = review_bulk_items(selected, fresh_items, fresh_depts)
        errors = [f"{r['source_row']}행: {message}" for r in reviews for message in r['errors']]
        if errors:
            raise ValueError(' / '.join(errors[:5]))
        draft['pending_save'] = {'reviews':reviews, 'current_rows':current}
        result = save_bulk_registration(selected, build_bulk_review_signature(reviews), draft['batch_id'])
    except (ValueError, PermissionError) as exc:
        draft.pop('pending_save', None)
        draft['error'] = True
        draft['error_detail'] = str(exc)
        st.rerun()
    except Exception:
        LOGGER.exception('Table bulk registration response uncertain')
        st.rerun()
    else:
        done = {r['row_id'] for r in result}
        draft['rows'] = [r for r in current if r['_bulk_id'] not in done]
        draft['batch_id'] = uuid.uuid4().hex
        draft['epoch'] += 1
        draft.pop('pending_save',None)
        st.session_state['hm_notice'] = f'{len(result):,}품목 등록 완료'
        st.rerun()


def render_registration_body():
    _bulk_require_master()
    mode = hm_view('등록 방법', ['개별 등록','구글시트 붙여넣기'], 'hm_registration_mode')
    if mode == '구글시트 붙여넣기':
        render_bulk_registration()
        return
    method = st.selectbox('등록할 품목', ['코드 없는 품목','심평원 품목 검색','심평원 코드 직접 조회'], key='hm_single_method')
    manual = method == '코드 없는 품목'
    selected = {} if manual else st.session_state.get('reg_selected')
    if selected is None:
        render_registration_search(method == '심평원 코드 직접 조회')
        return
    prefix = 'hm_single_'+safe_str(st.session_state.get('employee_id'))+'_'+str(st.session_state.get('reg_revision',0))+'_'+str(int(manual))
    state = st.session_state.setdefault(prefix, {'batch_id':uuid.uuid4().hex, 'epoch':0})
    pending = state.get('pending')
    if pending:
        st.warning('직전 등록 응답을 확인하지 못했습니다. 저장 결과를 먼저 조회하세요.')
        if st.button('저장 결과 조회', key=prefix+'_recover', type='primary'):
            try:
                # Result identity plus original input fields; derived audit and
                # official fields are preserved by the atomic write itself.
                iid = hm_registration_result(state['batch_id'], pending['expected'])
                if iid:
                    state.pop('pending',None)
                    st.session_state['reg_revision'] = st.session_state.get('reg_revision',0)+1
                    st.session_state['hm_notice'] = iid+' 등록 완료'
                    refresh()
                    st.rerun()
                else:
                    state.pop('pending',None)
                    st.info('저장된 품목이 없습니다. 같은 입력으로 다시 등록할 수 있습니다.')
            except Exception as exc:
                st.error(str(exc)[:220])
        return
    if not manual:
        st.caption('공식 확인: '+safe_str(selected.get('mcatCd'))+' · '+safe_str(selected.get('itmNm'))+' · '+money(selected.get('mxUnprc')))
    if state.pop('go_compare', False):
        st.session_state[prefix+'_view'] = '기존품목 비교'
    view = hm_view('신규 정보 보기', ['등록정보','기존품목 비교']+([] if manual else ['심평원 공식정보']), prefix+'_view')
    fields = ['관리품명','관리규격','관리단위','관리단위당수량','재고기준단위','대분류','중분류','업체_제품명','부서명','비고','OCS_수가코드','OCS_표준코드','사용여부']
    defaults = {f:'' for f in fields}
    defaults.update({'관리규격':safe_str(selected.get('nomNm')),'관리단위':safe_str(selected.get('unit')) or 'EA','관리단위당수량':'1','사용여부':'Y','등록방식':'일반','중복사유':''})
    values = state.setdefault('values', defaults)
    if view == '심평원 공식정보':
        details, source, _ = official_registration_details(selected)
        frame = detail_table([details], tuple(EXTRA))
        st.caption(source)
        st.dataframe(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(frame)))
        return
    if view == '기존품목 비교':
        _, rows = catalog()
        candidates = registration_candidates(rows, selected, values)
        st.caption('등록정보에서 입력 내용을 반영하면 비교 대상이 갱신됩니다.')
        frame = pd.DataFrame([{'품목ID':r.get('병원품목ID'),'품명':r.get('관리품명'),'규격':r.get('관리규격'),'단위':r.get('관리단위'),'포장':r.get('관리단위당수량'),'OCS 코드':r.get('OCS_수가코드'),'HIRA 코드':r.get('Hira_코드'),'비교 사유':' · '.join(why)} for _,r,why,_,_ in candidates])
        if frame.empty:
            st.info('입력된 정보에 해당하는 기존품목이 없습니다.')
        else:
            st.dataframe(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(frame)))
        return
    st.caption('한 행에 품목정보를 입력하고 저장하세요. OCS 코드·추가 항목은 표 오른쪽에 있습니다.')
    config = {f:st.column_config.TextColumn(master_item_field_label(f), width=300 if f=='관리품명' else 130) for f in fields}
    config.update({'등록방식':st.column_config.SelectboxColumn('등록방식',options=['일반','중복 허용'],width=110),
                   '중복사유':st.column_config.TextColumn('중복 허용 사유',width=220),
                   '사용여부':st.column_config.SelectboxColumn('사용',options=['Y','N'],width=65)})
    with st.form(prefix+'_form_'+str(state['epoch']), border=False):
        edited = st.data_editor(pd.DataFrame([values]), hide_index=True, use_container_width=True, num_rows='fixed',
                                height=108, row_height=32, column_config=config, key=prefix+'_grid_'+str(state['epoch']))
        a,b,c,_ = st.columns([1.3,1.6,1.1,4])
        save = a.form_submit_button('신규 품목 저장', type='primary', use_container_width=True)
        compare = b.form_submit_button('기존품목 비교', use_container_width=True)
        reset = c.form_submit_button('다시 입력', use_container_width=True)
    if reset:
        st.session_state.pop('reg_selected',None)
        st.session_state['reg_revision'] = st.session_state.get('reg_revision',0)+1
        st.rerun()
    if not (save or compare):
        return
    record = {k:hm_cell_text(v) for k,v in edited.iloc[0].to_dict().items()}
    state['values'] = record
    if compare:
        state['go_compare'] = True
        st.rerun()
    fields_to_save = {f:record.get(f,'') for f in fields}
    force = record.get('등록방식') == '중복 허용'
    reason = record.get('중복사유','')
    expected = dict(fields_to_save)
    try:
        # Normalize before retaining the reconciliation snapshot.
        expected = hm_single_registration_fields(expected, force=force, reason=reason)
        state['pending'] = {'expected':expected}
        iid = hm_save_single_registration(fields_to_save, selected, force=force, reason=reason, batch_id=state['batch_id'])
    except (ValueError, PermissionError) as exc:
        state.pop('pending',None)
        st.error(str(exc))
    except Exception:
        LOGGER.exception('Single registration response uncertain')
        st.rerun()
    else:
        state.pop('pending',None)
        st.session_state['hm_notice'] = iid+' 신규 품목 등록 완료'
        st.session_state.pop('reg_selected',None)
        st.session_state['reg_revision'] = st.session_state.get('reg_revision',0)+1
        st.rerun()




def new_item_popup():
    """Legacy entry point now renders inside the page."""
    render_registration_body()




def admin_popup(kind, record=None):
    """Compatibility entry point: render the editor inline, without a dialog."""
    if kind == '직원':
        render_employee_admin(query=safe_str((record or {}).get('사번')), create_new=record is None)
    else:
        render_department_admin(query=safe_str((record or {}).get('부서코드')), create_new=record is None)


def render_system_management():
    must_master()
    st.subheader('시스템관리')
    a, b, c = st.columns([1.2, 1.1, 3])
    view = a.selectbox('관리 대상', ['직원', '부서', '담당자 요청', 'PIN 발급'], key='hm_simple_admin_view')
    if view in ('직원', '부서'):
        mode = b.selectbox('작업', ['조회·수정', '신규 등록'], key='hm_simple_admin_mode_' + view)
        query = c.text_input('검색', placeholder='이름 · 부서 · 코드', key='hm_simple_admin_query_' + view, disabled=mode == '신규 등록')
        if view == '직원':
            render_employee_admin(query=query if mode == '조회·수정' else '', create_new=mode == '신규 등록')
        else:
            render_department_admin(query=query if mode == '조회·수정' else '', create_new=mode == '신규 등록')
    elif view == '담당자 요청':
        render_staff_admin()
    else:
        render_admin_pin()

STAFF_HEADERS=['요청ID','요청일시','부서코드','요청자사번','구분','대상사번','대상이름','비고','상태','처리자사번','처리일시']


def render_staff_request(user):
    st.markdown('#### 부서 담당자 요청')
    deps = request_cancel_departments(user)
    if not deps:
        return
    if not _admin_gate():
        return
    try:
        headers, rows = load('Hospital_Staff_Request')
        require_columns(headers, STAFF_HEADERS, 'Hospital_Staff_Request')
    except (WorksheetNotFound, ValueError):
        st.info('Hospital_Staff_Request 시트 설정 후 이용 가능합니다.'); return
    mode = hm_view('담당자 요청 보기', ['요청 내역', '새 요청'], key='hm_simple_staff_mode')
    if mode == '요청 내역':
        fields = ['부서', '요청일시', '구분', '대상사번', '대상이름', '비고', '상태']
        names = {code: name for name, code in deps.items()}
        visible = sorted([r for r in rows if r.get('부서코드') in names], key=lambda r: r.get('요청일시', ''), reverse=True)
        if not visible:
            st.info('담당자 요청 내역이 없습니다.'); return
        records = [{**{field: r.get(field, '') for field in fields}, '부서': names.get(r['부서코드'], '')} for r in visible]
        st.dataframe(pd.DataFrame(records, columns=fields), hide_index=True, use_container_width=True,
                     height=hm_grid_height(len(records)), row_height=32)
        return
    key = 'hm_simple_staff_new_' + hashlib.sha256(str((user['사번'], sorted(deps), st.session_state.get('hm_acting_dept'))).encode()).hexdigest()[:12]
    fields = ['부서', '구분', '대상사번', '대상이름', '비고']
    seed = [{field: (next(iter(deps)) if field == '부서' else '담당자 추가' if field == '구분' else '') for field in fields} for _ in range(3)]
    snapshots, grid_key = _admin_frozen_rows(key, seed)
    token_key = grid_key + '_batch'
    if token_key not in st.session_state:
        st.session_state[token_key] = uuid.uuid4().hex
    with st.form(key):
        edited = st.data_editor(pd.DataFrame(snapshots, columns=fields), hide_index=True, use_container_width=True,
            num_rows='fixed', height=hm_grid_height(len(snapshots)), row_height=32, key=grid_key,
            column_config={'부서': st.column_config.SelectboxColumn('부서', options=list(deps), width=130),
                           '구분': st.column_config.SelectboxColumn('구분', options=['담당자 추가', '담당자 변경', '담당자 해제'], width=130),
                           '대상사번': st.column_config.TextColumn('대상사번', width=100),
                           '대상이름': st.column_config.TextColumn('대상이름', width=110),
                           '비고': st.column_config.TextColumn('비고', width=350)})
        submitted = st.form_submit_button('요청 저장', type='primary')
    if submitted:
        try:
            count = save_staff_requests(user, edited.to_dict('records'), st.session_state[token_key])
            if count:
                _admin_save_notice(f'담당자 요청 {count}건을 저장했습니다.')
            else:
                st.info('대상 사번과 이름을 입력해 주세요.')
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
        except Exception:
            LOGGER.exception('Staff request table save failed')
            st.error('요청 저장 응답을 확인하지 못했습니다. 저장 결과를 먼저 확인해 주세요.')


def render_staff_admin():
    must_master()
    if not _admin_gate():
        return
    try:
        headers, rows = load('Hospital_Staff_Request')
        require_columns(headers, STAFF_HEADERS, 'Hospital_Staff_Request')
    except (WorksheetNotFound, ValueError):
        st.info('담당자 요청 시트 설정 후 이용 가능합니다.'); return
    scope = st.selectbox('표시할 요청', ['대기', '전체'], key='hm_simple_staff_scope')
    visible = sorted([r for r in rows if scope == '전체' or r.get('상태') == '대기'], key=lambda r: r.get('요청일시', ''), reverse=True)
    key = 'hm_simple_staff_admin_' + scope
    snapshots, grid_key = _admin_frozen_rows(key, visible)
    if not snapshots:
        st.info('대기 요청이 없습니다.' if scope == '대기' else '담당자 요청이 없습니다.'); return
    _, department_rows = departments()
    names = {r['부서코드']: r['부서명'] for r in department_rows}
    fields = ['처리', '상태', '부서', '구분', '대상사번', '대상이름', '비고', '요청일시', '요청자사번']
    output = [{**{field: r.get(field, '') for field in fields}, '처리': '유지', '부서': names.get(r.get('부서코드'), r.get('부서코드', ''))} for r in snapshots]
    st.caption('직원 표에서 권한을 조정한 뒤 처리 결과를 저장하세요. 요청 상태만 바뀝니다.')
    with st.form(key):
        edited = st.data_editor(pd.DataFrame(output, columns=fields), hide_index=True, use_container_width=True,
            height=hm_grid_height(len(output)), row_height=32, num_rows='fixed', key=grid_key,
            disabled=[field for field in fields if field != '처리'],
            column_config={'처리': st.column_config.SelectboxColumn('처리', options=['유지', '처리완료', '반려'], width=110),
                           '비고': st.column_config.TextColumn('비고', width=300)})
        submitted = st.form_submit_button('변경 저장', type='primary')
    if submitted:
        try:
            count = save_staff_decisions(snapshots, edited.to_dict('records'))
            if count:
                _admin_save_notice(f'담당자 요청 {count}건을 처리했습니다.')
            else:
                st.info('처리 열에서 결과를 선택해 주세요.')
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
        except Exception:
            LOGGER.exception('Staff decisions save failed')
            st.error('저장 응답을 확인하지 못했습니다. 저장 결과를 먼저 확인해 주세요.')





# Usage, inventory, and reporting — 2026-12-17.

INVENTORY_LEDGER_VERSION = '1'
INVENTORY_EXTRA_HEADERS = (
    '재고처리버전', '적용일', '적용일시', '원사용ID', '개정번호', '사용수량',
    '정정전수량', '정정사유', '실사목표', '실사사유', '기준수령서명', '실처리자사번', '대상자사번',
    '작업ID', '작업행ID', '작업행수', '작업해시',
)
INVENTORY_COUNT_REASONS = ('사용누락', '폐기', '기타/원인미확인', '일치', '초기확인')
INVENTORY_MAX_BATCH = 500


def _inventory_digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                    separators=(',', ':'), default=str).encode()).hexdigest()


def _inventory_integer(value, label='수량', *, signed=False, maximum=None):
    raw = safe_str(value).replace(',', '')
    if not re.fullmatch(r'-?\d+' if signed else r'\d+', raw):
        raise ValueError(f'{label}: 정수 수량을 확인해 주세요.')
    number = int(raw)
    if (not signed and number < 0) or maximum is not None and abs(number) > maximum:
        raise ValueError(f'{label}: 수량 범위를 확인해 주세요.')
    return number


def _inventory_time(value, *, end=False):
    raw = safe_str(value)
    if not raw:
        return None
    try:
        stamp = datetime.fromisoformat(raw.replace('Z', '+00:00'))
        if len(raw) == 10 and end:
            stamp = stamp.replace(hour=23, minute=59, second=59, microsecond=999999)
        return stamp.replace(tzinfo=KST) if stamp.tzinfo is None else stamp.astimezone(KST)
    except (TypeError, ValueError):
        raise ValueError(f'재고 기록 날짜 형식을 확인해 주세요: {raw[:40]}')


def _inventory_day(value, *, required=True):
    raw = safe_str(value)
    if not raw and not required:
        return ''
    if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', raw):
        raise ValueError('사용일·실사일은 YYYY-MM-DD 형식으로 입력해 주세요.')
    stamp = _inventory_time(raw)
    return stamp.date().isoformat()


def _inventory_key(row):
    key = (safe_str(row.get('부서코드')), safe_str(row.get('병원품목ID')))
    if not all(key):
        raise ValueError('재고 기록의 부서코드 또는 병원품목ID가 없습니다.')
    return key


def _inventory_unique(rows, field, label):
    found = {}
    for row in rows:
        value = safe_str(row.get(field))
        if not value or value in found:
            raise ValueError(f'{label}: {field}가 없거나 중복되었습니다.')
        found[value] = row
    return found


def _inventory_effective_at(day, stamp):
    """Today's event uses its actual time; a backdated entry is an end-of-day entry."""
    day = _inventory_day(day)
    recorded = _inventory_time(stamp)
    if day == recorded.date().isoformat():
        return recorded.isoformat(timespec='microseconds')
    return _inventory_time(day, end=True).isoformat(timespec='microseconds')


def _inventory_event_time(row):
    recorded = _inventory_time(row.get('처리일시'))
    if recorded is None:
        raise ValueError('재고 이력의 처리일시가 없습니다.')
    effective = _inventory_time(row.get('적용일시'))
    day = safe_str(row.get('적용일'))
    if effective is not None:
        if day and _inventory_day(day) != effective.date().isoformat():
            raise ValueError('재고 이력의 적용일과 적용일시가 다릅니다.')
        return effective
    if day:
        return _inventory_time(_inventory_effective_at(day, row['처리일시']))
    return recorded


def _inventory_compile(stock, requests, movements, items=(), *, validate_batches=False):
    """Compile old and new rows into an immutable, replayable ledger."""
    engine = {'baselines': {}, 'events': defaultdict(list), 'usage': {}, 'keys': set(),
              'items': {}, 'sources': defaultdict(lambda: {'stock': [], 'requests': [], 'movements': []})}
    if items:
        engine['items'] = _inventory_unique(items, '병원품목ID', 'Hospital_Master')
    stock_ids = set()
    for row in stock:
        key = _inventory_key(row)
        if key in engine['baselines']:
            raise ValueError('중복 부서재고: ' + str(key))
        sid = safe_str(row.get('재고ID'))
        if sid and sid in stock_ids:
            raise ValueError('재고ID가 중복되었습니다.')
        if sid:
            stock_ids.add(sid)
        quantity = manual_stock(row)
        dated = _inventory_time(row.get('실사일'))
        engine['baselines'][key] = {'quantity': quantity, 'dated': dated,
                                    'explicit': bool(safe_str(row.get('현재고'))), 'row': row}
        engine['sources'][key]['stock'].append(dict(row))
        engine['keys'].add(key)
    request_ids = _inventory_unique(requests, '신청ID', 'Hospital_Request') if requests else {}
    for rid, row in request_ids.items():
        key = _inventory_key(row)
        engine['sources'][key]['requests'].append(dict(row))
        engine['keys'].add(key)
        if row.get('처리상태') != '수령완료':
            continue
        quantity = posint(row.get('출고수량') or row.get('신청수량')) * posint(row.get('환산수량') or '1')
        # Missing receipt dates are never replaced with an approval/request date.
        stamp = _inventory_time(row.get('수령일'))
        engine['events'][key].append({'kind': 'receipt', 'id': rid, 'at': stamp,
                                      'quantity': quantity, 'row': row, 'order': (0, int(row.get('_row', 0)))})
    by_id = _inventory_unique(movements, '이력ID', 'Hospital_Movement') if movements else {}
    corrections = defaultdict(list)
    batches = defaultdict(list)
    for index, (rid, row) in enumerate(by_id.items()):
        key = _inventory_key(row)
        engine['keys'].add(key)
        engine['sources'][key]['movements'].append(dict(row))
        if safe_str(row.get('작업ID')):
            batches[safe_str(row['작업ID'])].append(row)
        delta = _inventory_integer(row.get('변동수량'), '재고 변동수량', signed=True)
        stamp = _inventory_event_time(row)
        kind = safe_str(row.get('구분'))
        if safe_str(row.get('재고처리버전')) not in ('', INVENTORY_LEDGER_VERSION):
            raise ValueError('지원하지 않는 재고 이력 버전입니다. MASTER가 확인해 주세요.')
        event = {'id': rid, 'at': stamp, 'row': row, 'key': key,
                 'order': (1, int(row.get('_row', index + 2))), 'delta': delta}
        if kind == '사용정정':
            root = safe_str(row.get('원사용ID'))
            if not root or delta != 0:
                raise ValueError('사용 정정 이력의 원사용ID 또는 변동수량을 확인해 주세요.')
            corrections[root].append(row)
            continue
        if kind == '사용':
            if delta > 0:
                raise ValueError('사용 이력의 변동수량은 0 이하이어야 합니다.')
            quantity = -delta
            if safe_str(row.get('사용수량')) and _inventory_integer(row['사용수량'], '사용수량') != quantity:
                raise ValueError('원사용 이력의 사용수량과 변동수량이 다릅니다.')
            event.update(kind='usage', quantity=quantity)
            record = {'usage_id': rid, 'department_code': key[0], 'item_id': key[1],
                      'effective_date': stamp.date().isoformat(), 'effective_at': stamp.isoformat(),
                      'quantity': quantity, 'original_quantity': quantity,
                      'unit': safe_str(row.get('재고단위')).upper(), 'actor_id': safe_str(row.get('처리자사번')),
                      'operator_id': safe_str(row.get('실처리자사번')) or safe_str(row.get('처리자사번')),
                      'memo': safe_str(row.get('비고')), 'revision': 0, 'corrected_at': '',
                      'correction_reason': '', 'source': 'direct', 'row': dict(row), 'revisions': [],
                      '_at': stamp, '_event': event}
            engine['usage'][rid] = record
        elif kind in ('실사', '초기재고') or safe_str(row.get('실사목표')):
            raw_target = row.get('실사목표') if safe_str(row.get('실사목표')) else row.get('처리후재고')
            if safe_str(raw_target):
                event.update(kind='count', target=_inventory_integer(raw_target, '실사 잔량'),
                             reason=safe_str(row.get('실사사유')) or '기타/원인미확인')
            else:
                # Preserve incomplete legacy adjustments, but do not invent a physical anchor.
                event.update(kind='adjustment', warning='과거 실사의 처리후재고가 없어 실사 기준점으로 사용할 수 없습니다.')
        else:
            event.update(kind='adjustment')
        engine['events'][key].append(event)
    for batch_id, rows in batches.items():
        sizes = {_inventory_integer(r.get('작업행수'), '작업행수') for r in rows}
        hashes = {safe_str(r.get('작업해시')) for r in rows}
        ordinals = [safe_str(r.get('작업행ID')) for r in rows]
        expected_size = next(iter(sizes), 0)
        if (len(sizes) != 1 or expected_size < len(rows) or validate_batches and expected_size != len(rows)
                or len(set(ordinals)) != len(rows) or not all(ordinals) or len(hashes) != 1 or not all(hashes)):
            raise ValueError('일부 재고 저장 결과가 누락되었거나 중복되었습니다. 추가 저장 전에 MASTER가 확인해 주세요.')
    for root, rows in corrections.items():
        if root not in engine['usage']:
            raise ValueError('사용 정정의 원사용 기록을 찾을 수 없습니다.')
        record = engine['usage'][root]
        revisions = {}
        for row in rows:
            revision = _inventory_integer(row.get('개정번호'), '사용 정정 개정번호')
            if revision < 1 or revision in revisions:
                raise ValueError('사용 정정 개정번호가 중복되었거나 잘못되었습니다.')
            if _inventory_key(row) != (record['department_code'], record['item_id']):
                raise ValueError('사용 정정의 부서 또는 품목이 원사용과 다릅니다.')
            if safe_str(row.get('재고단위')).upper() != record['unit']:
                raise ValueError('사용 정정의 기준단위가 원사용과 다릅니다.')
            if _inventory_event_time(row) != record['_at']:
                raise ValueError('사용 정정의 사용일은 원사용일과 같아야 합니다.')
            revisions[revision] = row
        if sorted(revisions) != list(range(1, len(revisions) + 1)):
            raise ValueError('사용 정정 개정 이력이 연속되지 않습니다.')
        quantity = record['original_quantity']
        for revision in sorted(revisions):
            row = revisions[revision]
            if _inventory_integer(row.get('정정전수량'), '정정 전 수량') != quantity:
                raise ValueError('사용 정정의 이전 수량이 일치하지 않습니다.')
            quantity = _inventory_integer(row.get('사용수량'), '정정 사용수량', maximum=100000000)
            record.update(quantity=quantity, revision=revision, corrected_at=safe_str(row.get('처리일시')),
                          correction_reason=safe_str(row.get('정정사유')))
            record['revisions'].append(dict(row))
        record['_event']['quantity'] = quantity
        record['_event']['delta'] = -quantity
    for key, events in engine['events'].items():
        events.sort(key=lambda event: (event['at'] or datetime.min.replace(tzinfo=KST), event['order']))
    return engine


def _inventory_replay(engine, key, *, cutoff=None, inclusive=True):
    baseline = engine['baselines'].get(key)
    balance = baseline['quantity'] if baseline else 0
    historical = cutoff is not None
    known = bool(baseline and baseline['explicit'] and
                 (not historical or baseline['dated'] is not None and
                  (baseline['dated'] <= cutoff if inclusive else baseline['dated'] < cutoff)))
    warnings = []
    if historical and baseline and baseline['explicit'] and baseline['dated'] is None:
        warnings.append('기초재고 기준일이 없어 과거 재고를 확정할 수 없습니다.')
    last_count_at = baseline['dated'].isoformat() if baseline and baseline['dated'] and known else ''
    last_count_qty = baseline['quantity'] if last_count_at else None
    last_count_id = ''
    all_events = engine['events'].get(key, [])
    undated = [event for event in all_events if event['kind'] == 'receipt' and event['at'] is None]
    undated_signature = _inventory_digest(sorted((event['id'], event['quantity']) for event in undated))
    ambiguous = bool(undated and any(event['kind'] == 'count' for event in all_events))
    if ambiguous:
        warnings.append('수령일이 없는 기록과 실사가 함께 있어 순서를 확인할 수 없습니다. 기존 합계는 유지하며 오늘 실물 수량 확인이 필요합니다.')
    applied = []
    for event in all_events:
        stamp = event['at']
        if stamp is not None and cutoff is not None and (stamp > cutoff if inclusive else stamp >= cutoff):
            continue
        before, before_known = balance, known
        received = direct = estimated = adjustment = 0
        if event['kind'] == 'receipt':
            received = event['quantity']
            balance += received
            # A confirmed receipt establishes an application stock record. This is
            # separate from whether somebody has physically counted the stock.
            if not historical or baseline is None and stamp is not None and not undated:
                known = True
            if stamp is None:
                if historical:
                    known = False
                warnings.append('수령일이 없는 과거 수령량은 기간별로 배분할 수 없습니다.')
        elif event['kind'] == 'usage':
            direct = event['quantity']
            balance -= direct
            if not historical:
                known = True
        elif event['kind'] == 'count':
            resolved = bool(safe_str(event['row'].get('재고처리버전')) == INVENTORY_LEDGER_VERSION and
                            safe_str(event['row'].get('기준수령서명')) == undated_signature)
            if ambiguous and not resolved:
                # There is no defensible order for an undated receipt and a
                # legacy count. Preserve the legacy current sum, never silently
                # move the receipt before the anchor and reduce existing stock.
                adjustment = event['delta']
                balance += adjustment
                if historical:
                    known = False
                last_count_at, last_count_qty, last_count_id = stamp.isoformat(), event['target'], event['id']
                applied.append({**event, 'before': before, 'after': balance, 'before_known': before_known,
                                'after_known': known, 'received': 0, 'direct_used': 0, 'estimated_used': 0,
                                'used': 0, 'adjustment': adjustment, 'applied_delta': adjustment})
                continue
            if resolved:
                ambiguous = False
            balance = event['target']
            difference = balance - before
            if event['reason'] == '사용누락' and before_known and difference < 0:
                estimated = -difference
            else:
                adjustment = difference
            known = True
            last_count_at = stamp.isoformat()
            last_count_qty = balance
            last_count_id = event['id']
        else:
            adjustment = event['delta']
            balance += adjustment
            if event.get('warning'):
                warnings.append(event['warning'])
        applied.append({**event, 'before': before, 'after': balance, 'before_known': before_known,
                        'after_known': known, 'received': received, 'direct_used': direct,
                        'estimated_used': estimated, 'used': direct + estimated,
                        'adjustment': adjustment, 'applied_delta': balance - before})
    if ambiguous and historical:
        known = False
    if not ambiguous:
        warnings = [warning for warning in warnings if not warning.startswith('수령일이 없는 기록과 실사가 함께 있어')]
    return {'computed_quantity': balance, 'quantity': balance if known else None,
            'known': known, 'last_count_at': last_count_at, 'last_count_qty': last_count_qty,
            'last_count_id': last_count_id, 'ambiguous': ambiguous, 'undated_receipt_signature': undated_signature,
            'warnings': list(dict.fromkeys(warnings)), 'events': applied}


def _inventory_permissions(user, *, fresh=False):
    deps = request_cancel_departments(user, fresh=fresh)
    if can_view_purchase_price(user):
        # MASTER may inspect historical entries of a subsequently inactive department.
        h, rows = (sheet_data if fresh else load)('Dept')
        require_columns(h, DEPT_REQUIRED, 'Dept')
        for row in rows:
            if safe_str(row.get('부서명')) and safe_str(row.get('부서코드')):
                deps.setdefault(row['부서명'], row['부서코드'])
    return deps


def inventory_data(user, *, fresh=False):
    reader = sheet_data if fresh else load
    sh, stock = reader('Hospital_Stock'); require_columns(sh, STOCK_REQUIRED, 'Hospital_Stock')
    rh, requests = reader('Hospital_Request'); require_columns(rh, REQUEST_REQUIRED, 'Hospital_Request')
    mh, movements = movement_rows(required=True, fresh=fresh)
    ih, items = reader('Hospital_Master'); require_columns(ih, MASTER_REQUIRED, 'Hospital_Master')
    dh, departments_rows = reader('Dept'); require_columns(dh, DEPT_REQUIRED, 'Dept')
    _inventory_unique(departments_rows, '부서코드', 'Dept')
    department_names = [safe_str(row.get('부서명')) for row in departments_rows]
    if not all(department_names) or len(set(department_names)) != len(department_names):
        raise ValueError('Dept: 부서명이 없거나 중복되었습니다.')
    allowed = _inventory_permissions(user, fresh=fresh)
    # Validate IDs globally before restricting records to this user's departments.
    _inventory_compile(stock, requests, movements, items, validate_batches=True)
    codes = set(allowed.values())
    data = {'stock': [r for r in stock if r.get('부서코드') in codes],
            'requests': [r for r in requests if r.get('부서코드') in codes],
            'movements': [r for r in movements if r.get('부서코드') in codes],
            'items': items, 'departments': departments_rows, 'allowed_departments': allowed,
            'headers': {'stock': sh, 'requests': rh, 'movements': mh, 'items': ih},
            'user': dict(user), 'is_master': can_view_purchase_price(user),
            '_all_movements': movements}
    data['_engine'] = _inventory_compile(data['stock'], data['requests'], data['movements'], items)
    data['states'] = {key: inventory_snapshot(data, key[0], key[1]) for key in sorted(data['_engine']['keys'])}
    data['usage_records'] = inventory_usage_records(data)
    return data


def inventory_snapshot(data, department_code, item_id, as_of=None):
    key = (safe_str(department_code), safe_str(item_id))
    if key[0] not in set(data['allowed_departments'].values()):
        raise PermissionError('조회 가능한 부서가 아닙니다.')
    engine = data['_engine']
    cutoff = _inventory_time(as_of, end=True) if as_of is not None else None
    state = _inventory_replay(engine, key, cutoff=cutoff)
    item = engine['items'].get(key[1], {})
    pack = None
    try:
        order_unit, base, factor = pack_details(item, strict=True)
        pack = [order_unit, base, factor]
    except ValueError as exc:
        base, factor = safe_str(item.get('재고기준단위')) or safe_str(item.get('관리단위')), None
        state['warnings'].append(str(exc))
    signature = _inventory_digest({'records': engine['sources'].get(key, {}),
                                   'pack': {field: item.get(field, '') for field in
                                            ('병원품목ID', '관리단위', '관리단위당수량', '재고기준단위', '사용여부')}})
    this_month = _inventory_time(now()).date().isoformat()[:7]
    state.update(department_code=key[0], item_id=key[1], dept=key[0], item=key[1],
                 unit=base, base=base, factor=factor, pack=pack, signature=signature,
                 current=state['quantity'], status='미확인' if not state['known'] else '재고 없음' if state['computed_quantity'] == 0 else '보유',
                 received_month=sum(e['received'] for e in state['events'] if e['at'] is not None and e['at'].date().isoformat().startswith(this_month)),
                 usage_month=sum(e['used'] for e in state['events'] if e['at'] is not None and e['at'].date().isoformat().startswith(this_month)))
    state.pop('events', None)
    return state


def inventory_usage_records(data, department_code=None, item_id=None, start=None, end=None):
    if start is not None:
        start = _inventory_day(start)
    if end is not None:
        end = _inventory_day(end)
    engine = data['_engine']
    output = []
    user = data.get('user', {})
    month = _inventory_time(now()).date().isoformat()[:7]
    for original in engine['usage'].values():
        record = {k: v for k, v in original.items() if not k.startswith('_')}
        key = (record['department_code'], record['item_id'])
        if department_code is not None and key[0] != department_code or item_id is not None and key[1] != item_id:
            continue
        day = record['effective_date']
        if start is not None and day < start or end is not None and day > end:
            continue
        later_counts = [e for e in engine['events'].get(key, []) if e['kind'] == 'count' and
                        (e['at'], e['order']) > (original['_at'], original['_event']['order'])]
        closed = bool(later_counts) or day[:7] != month
        own = record['actor_id'] == safe_str(user.get('사번'))
        can_correct = bool(not st.session_state.get('preview_user') and not st.session_state.get('forced_change') and
                           (data.get('is_master') or own and not closed and safe_str(user.get('권한')).upper() == 'USER'))
        hint = '' if can_correct else '본인의 이번 달 사용 중 이후 실사로 확정되지 않은 기록만 정정할 수 있습니다. MASTER에게 요청하세요.'
        record.update(closed=closed, protected_by_later_count=bool(later_counts), can_correct=can_correct,
                      correction_hint=hint, latest_count_at=later_counts[-1]['at'].isoformat() if later_counts else '',
                      signature=_inventory_digest([record['row'], record['revisions']]))
        record['kind'] = 'direct'
        output.append(record)
    for key in sorted(engine['keys']):
        if department_code is not None and key[0] != department_code or item_id is not None and key[1] != item_id:
            continue
        for event in _inventory_replay(engine, key)['events']:
            if not event['estimated_used']:
                continue
            day = event['at'].date().isoformat()
            if start is not None and day < start or end is not None and day > end:
                continue
            row = event['row']
            output.append({'usage_id': 'count:' + event['id'], 'department_code': key[0], 'item_id': key[1],
                           'effective_date': day, 'effective_at': event['at'].isoformat(),
                           'quantity': event['estimated_used'], 'original_quantity': max(0, -event['delta']),
                           'unit': safe_str(row.get('재고단위')), 'actor_id': safe_str(row.get('처리자사번')),
                           'operator_id': safe_str(row.get('실처리자사번')) or safe_str(row.get('처리자사번')),
                           'memo': safe_str(row.get('비고')), 'revision': 0, 'corrected_at': '', 'correction_reason': '',
                           'source': 'estimated', 'kind': 'estimated', 'row': dict(row), 'revisions': [],
                           'closed': True, 'protected_by_later_count': True, 'can_correct': False,
                           'correction_hint': '실사 차이에서 계산한 미기록 사용량입니다. 직접 입력한 사용량과 중복 차감하지 않습니다.',
                           'latest_count_at': event['at'].isoformat(), 'signature': _inventory_digest(row)})
    output.sort(key=lambda row: (row['effective_at'], row['usage_id']), reverse=True)
    return output


def inventory_period(data, start, end, department_codes=None, item_ids=None):
    start, end = _inventory_day(start), _inventory_day(end)
    if start > end:
        raise ValueError('조회 시작일은 종료일보다 늦을 수 없습니다.')
    left, right = _inventory_time(start), _inventory_time(end, end=True)
    engine = data['_engine']
    allowed = set(data['allowed_departments'].values())
    if department_codes is not None:
        requested = {department_codes} if isinstance(department_codes, str) else set(department_codes)
        if not requested <= allowed:
            raise PermissionError('조회 가능한 부서가 아닙니다.')
        allowed = requested
    chosen = None if item_ids is None else {item_ids} if isinstance(item_ids, str) else set(item_ids)
    output = []
    for key in sorted(engine['keys']):
        if key[0] not in allowed or chosen is not None and key[1] not in chosen:
            continue
        opening = _inventory_replay(engine, key, cutoff=left, inclusive=False)
        closing = _inventory_replay(engine, key, cutoff=right)
        current = inventory_snapshot(data, *key)
        events = [e for e in closing['events'] if e['at'] is not None and left <= e['at'] <= right]
        total = {field: sum(event[field] for event in events) for field in
                 ('received', 'used', 'direct_used', 'estimated_used', 'adjustment')}
        output.append({'dept': key[0], 'item': key[1], 'department_code': key[0], 'item_id': key[1],
                       'unit': current['unit'], 'opening': opening['quantity'], 'opening_known': opening['known'],
                       'opening_computed': opening['computed_quantity'], 'closing': closing['quantity'],
                       'closing_known': closing['known'], 'closing_computed': closing['computed_quantity'],
                       'current': current['quantity'], 'current_known': current['known'], 'known': current['known'],
                       'last_count_at': current['last_count_at'], **total,
                       'opening_warning': ' / '.join(opening['warnings']), 'closing_warning': ' / '.join(closing['warnings']),
                       'warnings': list(dict.fromkeys(opening['warnings'] + closing['warnings'] + current['warnings']))})
    return output


def stock_totals(stock_rows, request_rows, movements=None):
    """Compatibility mapping; new screens separately display unknown quantities as unknown."""
    rows = movement_rows()[1] if movements is None else movements
    engine = _inventory_compile(stock_rows, request_rows, rows)
    return {key: _inventory_replay(engine, key)['computed_quantity'] for key in engine['keys']}


def _inventory_principal(user):
    require_real_session_write()
    if st.session_state.get('forced_change'):
        raise PermissionError('비밀번호 변경을 마친 후 재고를 저장해 주세요.')
    _, employees_rows = sheet_data('Emp')
    by_id = _inventory_unique(employees_rows, '사번', 'Emp')
    login = by_id.get(safe_str(st.session_state.get('employee_id')))
    if not login or not active(login.get('사용여부')):
        raise PermissionError('로그인 권한이 변경되었습니다.')
    if safe_str(login.get('변경필요')).upper() == 'Y':
        raise PermissionError('비밀번호 변경을 마친 후 재고를 저장해 주세요.')
    principal = workflow_principal(user)
    role = safe_str(principal.get('권한')).upper()
    if role not in ('MASTER', 'USER'):
        raise PermissionError('재고 처리 권한이 없습니다.')
    if role == 'MASTER':
        must_master()
    return principal


def _inventory_check_unit(data, key, expected_pack=None):
    item = data['_engine']['items'].get(key[1])
    if not item:
        raise ValueError('품목 마스터에서 선택 품목을 찾을 수 없습니다.')
    pack = list(pack_details(item, strict=True))
    if expected_pack is not None:
        try:
            supplied = [safe_str(expected_pack[0]).upper(), safe_str(expected_pack[1]).upper(),
                        _inventory_integer(expected_pack[2], '포장수량')]
        except (IndexError, KeyError, TypeError):
            raise ValueError('선택 당시의 품목 단위를 다시 확인해 주세요.')
        if len(expected_pack) != 3 or supplied != pack:
            raise ValueError('품목 단위 또는 포장수량이 변경되었습니다. 다시 조회해 주세요.')
    base = pack[1].upper()
    for row in data['stock'] + data['movements']:
        if _inventory_key(row) == key and safe_str(row.get('재고단위')).upper() != base:
            raise ValueError('기존 재고 이력의 기준단위가 현재 품목과 다릅니다. MASTER가 확인해 주세요.')
    for row in data['requests']:
        if _inventory_key(row) == key and row.get('처리상태') == '수령완료':
            recorded = safe_str(row.get('재고기준단위')).upper()
            if recorded and recorded != base:
                raise ValueError('수령 당시의 재고기준단위가 현재 품목과 다릅니다.')
    return pack


def _inventory_access(data, actions, *, existing=False):
    allowed = set(data['allowed_departments'].values())
    active_codes = {r['부서코드'] for r in data['departments'] if active(r.get('사용여부'))}
    for action in actions:
        code = safe_str(action.get('department_code'))
        if code not in allowed:
            raise PermissionError('현재 권한으로 처리 가능한 부서가 아닙니다.')
        if not existing and action.get('kind') != 'correct' and code not in active_codes:
            raise PermissionError('사용 중인 부서에서만 새 사용량·실사를 입력할 수 있습니다.')


def _inventory_make_plan(principal, actions, data, prepared_at):
    if not isinstance(actions, (list, tuple)) or not actions or len(actions) > INVENTORY_MAX_BATCH:
        raise ValueError(f'한 번에 1~{INVENTORY_MAX_BATCH}개 항목을 선택해 주세요.')
    if any(not isinstance(a, dict) for a in actions):
        raise ValueError('재고 입력 목록의 형식을 확인해 주세요.')
    _inventory_access(data, actions)
    today = _inventory_time(now()).date().isoformat()
    prepared = _inventory_time(prepared_at)
    if prepared is None or prepared > _inventory_time(now()) + timedelta(seconds=2):
        raise ValueError('검토 시각을 확인할 수 없습니다. 다시 검토해 주세요.')
    actor = safe_str(st.session_state.get('employee_id'))
    owner = safe_str(principal.get('사번'))
    normalized, preview, templates = [], [], []
    original_states = {}
    modified_rows = list(data['movements'])
    working = data['_engine']
    next_row = max([1] + [int(r.get('_row', 1)) for r in data['_all_movements']]) + 1
    seen = set()
    for index, raw in enumerate(actions):
        kind = safe_str(raw.get('kind'))
        if kind not in ('usage', 'count', 'correct'):
            raise ValueError('재고 처리 종류를 확인해 주세요.')
        key = (safe_str(raw.get('department_code')), safe_str(raw.get('item_id')))
        if not all(key):
            raise ValueError('부서와 품목을 선택해 주세요.')
        pack = _inventory_check_unit(data, key, raw.get('expected_pack'))
        original = original_states.setdefault(key, inventory_snapshot(data, *key))
        if raw.get('expected_snapshot') and safe_str(raw['expected_snapshot']) != original['signature']:
            raise ValueError('조회한 뒤 재고 또는 사용 기록이 변경되었습니다. 다시 조회해 주세요.')
        quantity = _inventory_integer(raw.get('quantity'), '입력 수량', maximum=100000000)
        if kind == 'usage' and quantity < 1:
            raise ValueError('사용량은 1 이상이어야 합니다.')
        memo = safe_str(raw.get('memo'))
        if len(memo) > 1000:
            raise ValueError('비고는 1,000자 이내로 입력해 주세요.')
        reason = safe_str(raw.get('reason'))
        root, revision, old_quantity = '', 0, None
        effective_day = safe_str(raw.get('effective_date')) or today
        if kind == 'correct':
            root = safe_str(raw.get('usage_id'))
            record = working['usage'].get(root)
            if not record or (record['department_code'], record['item_id']) != key:
                raise ValueError('정정할 원사용 기록을 다시 선택해 주세요.')
            effective_day = safe_str(raw.get('effective_date')) or record['effective_date']
            if _inventory_day(effective_day) != record['effective_date']:
                raise ValueError('정정은 원사용일에 반영됩니다. 사용일을 바꿀 수 없습니다.')
            revision, old_quantity = record['revision'], record['quantity']
            if raw.get('expected_revision') is not None and _inventory_integer(raw['expected_revision'], '이전 개정번호') != revision:
                raise ValueError('선택한 사용량이 이미 정정되었습니다. 다시 조회해 주세요.')
            if not reason or len(reason) > 300:
                raise ValueError('정정 사유를 1~300자로 입력해 주세요.')
            if quantity == old_quantity:
                raise ValueError('기존 사용량과 수정 사용량이 같습니다. 변경할 수량을 입력해 주세요.')
            later = [e for e in working['events'].get(key, []) if e['kind'] == 'count' and
                     (e['at'], e['order']) > (record['_at'], record['_event']['order'])]
            if not data['is_master'] and (record['actor_id'] != owner or later or effective_day[:7] != today[:7]):
                raise PermissionError('본인의 이번 달 사용 중 이후 실사로 확정되지 않은 기록만 정정할 수 있습니다. MASTER에게 요청하세요.')
            effective_at = record['effective_at']
        else:
            effective_day = _inventory_day(effective_day)
            effective_at = _inventory_effective_at(effective_day, prepared_at)
        if effective_day > today:
            raise ValueError('미래 날짜로 사용량이나 실사를 저장할 수 없습니다.')
        if not data['is_master'] and effective_day[:7] != today[:7]:
            raise PermissionError('지난달 사용량·실사 입력은 MASTER에게 요청하세요.')
        marker = (kind, root if kind == 'correct' else key)
        if marker in seen:
            raise ValueError('같은 품목 또는 원사용 기록이 중복 선택되었습니다.')
        seen.add(marker)
        point = _inventory_time(effective_at)
        before_state = _inventory_replay(working, key)
        before_point = _inventory_replay(working, key, cutoff=point)
        if effective_day == today and kind != 'correct':
            # An undated legacy Stock baseline is valid for a current operation,
            # even though it cannot establish a past reporting balance.
            before_point = before_state
        if before_state.get('ambiguous') and (kind != 'count' or effective_day != today):
            raise ValueError('과거 수령·실사의 순서가 불명확합니다. 먼저 오늘 실물 수량을 실사로 확인해 주세요.')
        later_counts = [e for e in working['events'].get(key, []) if e['kind'] == 'count' and e['at'] > point]
        if kind != 'correct' and not data['is_master'] and later_counts:
            raise PermissionError('이후 실사로 확정된 기간의 입력은 MASTER에게 요청하세요.')
        if kind == 'usage' and not before_point['known']:
            raise ValueError('재고가 확인되지 않은 품목입니다. 먼저 현재 실물 수량을 등록해 주세요.')
        if kind == 'count':
            if reason not in INVENTORY_COUNT_REASONS:
                raise ValueError('실사 차이의 사유를 선택해 주세요.')
            if not before_point['known'] and not before_point.get('ambiguous') and reason != '초기확인':
                raise ValueError('최초 재고 확인은 사유를 초기확인으로 선택해 주세요.')
            if before_point.get('ambiguous') and reason in ('사용누락', '폐기', '일치'):
                raise ValueError('순서가 불명확한 과거 기록의 차이를 사용·폐기로 추정할 수 없습니다. 기타/원인미확인을 선택해 주세요.')
            if reason == '일치' and (not before_point['known'] or quantity != before_point['computed_quantity']):
                raise ValueError('실측 수량이 장부 수량과 다릅니다. 차이 사유를 선택해 주세요.')
            if reason in ('사용누락', '폐기') and quantity > before_point['computed_quantity']:
                raise ValueError('실물 수량이 더 많습니다. 사용누락·폐기 이외의 사유를 선택해 주세요.')
        action = {'kind': kind, 'department_code': key[0], 'item_id': key[1], 'quantity': quantity,
                  'effective_date': effective_day, 'effective_at': effective_at, 'memo': memo,
                  'reason': reason, 'expected_pack': pack}
        if raw.get('expected_snapshot'):
            action['expected_snapshot'] = safe_str(raw['expected_snapshot'])
        if kind == 'correct':
            action.update(usage_id=root, expected_revision=revision)
        temp_id = '__inventory_review_' + _inventory_digest([prepared_at, actor, owner, index, action])[:32]
        row = {'이력ID': temp_id, '처리일시': prepared_at, '부서코드': key[0], '병원품목ID': key[1],
               '구분': {'usage': '사용', 'count': '실사', 'correct': '사용정정'}[kind],
               '재고단위': pack[1], '처리자사번': owner, '비고': delegated_memo(principal, memo, '재고처리'),
               '재고처리버전': INVENTORY_LEDGER_VERSION, '적용일': effective_day, '적용일시': effective_at,
               '실처리자사번': actor, '대상자사번': owner, '_row': next_row + index}
        if kind == 'usage':
            row.update(변동수량=-quantity, 사용수량=quantity, 개정번호=0,
                       처리전재고=before_point['computed_quantity'], 처리후재고=before_point['computed_quantity'] - quantity)
        elif kind == 'count':
            row.update(변동수량=quantity - before_point['computed_quantity'], 실사목표=quantity, 실사사유=reason,
                       기준수령서명=before_point['undated_receipt_signature'],
                       처리전재고=before_point['computed_quantity'], 처리후재고=quantity)
        else:
            row.update(변동수량=0, 원사용ID=root, 개정번호=revision + 1, 사용수량=quantity,
                       정정전수량=old_quantity, 정정사유=reason, 대상자사번=record['actor_id'],
                       처리전재고=before_state['computed_quantity'], 처리후재고=before_state['computed_quantity'])
        row = {field: value if field == '_row' else safe_str(value) for field, value in row.items()}
        modified_rows.append(row)
        working = _inventory_compile(data['stock'], data['requests'], modified_rows, data['items'])
        after_state = _inventory_replay(working, key)
        if any(e['after_known'] and e['after'] < 0 for e in after_state['events']):
            raise ValueError('입력한 사용량으로 재고가 음수가 됩니다. 사용일과 실물 수량을 확인해 주세요.')
        if kind == 'correct':
            row['처리후재고'] = safe_str(after_state['computed_quantity'])
        actual_event = next((e for e in after_state['events'] if e['id'] == temp_id), None)
        delta = after_state['computed_quantity'] - before_state['computed_quantity']
        point_before = before_state['quantity'] if kind == 'correct' else before_point['quantity']
        point_after = after_state['quantity'] if kind == 'correct' else actual_event['after']
        warnings = []
        if later_counts or kind == 'correct' and later:
            warnings.append('이후 확정 실사가 있어 해당 실사 이후의 현재고는 유지됩니다.')
        if kind == 'count' and not before_point['known']:
            warnings.append('최초 실물 수량을 현재 잔량으로 설정합니다. 기존 수령량을 다시 더하지 않습니다.')
        preview.append({'kind': kind, 'department_code': key[0], 'item_id': key[1],
                        'quantity': quantity, 'effective_date': effective_day, 'unit': pack[1],
                        'reason': reason, 'before': point_before, 'after': point_after,
                        'delta': delta, 'current_before': before_state['quantity'], 'current_after': after_state['quantity'],
                        'current_impact': delta, 'known': before_state['known'],
                        'protected_by_later_count': bool(later_counts or kind == 'correct' and later),
                        'previous_quantity': old_quantity, 'usage_id': root, 'warnings': warnings})
        normalized.append(action)
        templates.append(row)
    affected = sorted(original_states)
    payload_hash = _inventory_digest({'actions': normalized, 'owner': owner, 'operator': actor})
    signature = _inventory_digest({'payload': payload_hash,
                                   'snapshots': [(key, original_states[key]['signature']) for key in affected],
                                   'permission': [principal.get('권한'), sorted(data['allowed_departments'].items())],
                                   'prepared_at': prepared_at})
    return {'version': INVENTORY_LEDGER_VERSION, 'actions': normalized, 'preview': preview,
            'signature': signature, 'payload_hash': payload_hash, 'prepared_at': prepared_at,
            'owner_id': owner, 'operator_id': actor, 'rows': templates,
            'states': {key: _inventory_replay(working, key) for key in affected}}


def inventory_prepare(user, actions):
    with request_write_lock():
        principal = _inventory_principal(user)
        data = inventory_data(principal, fresh=True)
        normalized = []
        for action in actions:
            if not isinstance(action, dict):
                raise ValueError('재고 입력 목록의 형식을 확인해 주세요.')
            copied = dict(action)
            copied.setdefault('department_code', copied.get('dept'))
            copied.setdefault('item_id', copied.get('item'))
            normalized.append(copied)
        return _inventory_make_plan(principal, normalized, data, now())


def _inventory_plan_identity(principal, plan, batch_id):
    if not isinstance(plan, dict) or plan.get('version') != INVENTORY_LEDGER_VERSION or not plan.get('signature'):
        raise ValueError('검토 결과가 없습니다. 내용을 다시 검토해 주세요.')
    actions, rows = plan.get('actions'), plan.get('rows')
    if (not isinstance(actions, list) or not actions or len(actions) > INVENTORY_MAX_BATCH
            or not isinstance(rows, list) or len(rows) != len(actions)
            or any(not isinstance(action, dict) for action in actions)
            or any(not isinstance(row, dict) for row in rows)
            or not re.fullmatch(r'[0-9a-f]{64}', safe_str(plan.get('signature')))
            or not re.fullmatch(r'[0-9a-f]{64}', safe_str(plan.get('payload_hash')))):
        raise ValueError('검토 결과 형식이 변경되었습니다. 다시 검토해 주세요.')
    if not re.fullmatch(r'[A-Za-z0-9_-]{8,100}', safe_str(batch_id)):
        raise ValueError('저장 작업 식별정보를 다시 생성해 주세요.')
    owner = safe_str(principal.get('사번'))
    actor = safe_str(st.session_state.get('employee_id'))
    if plan.get('owner_id') != owner or plan.get('operator_id') != actor:
        raise PermissionError('검토한 직원 또는 로그인 계정이 변경되었습니다.')
    if _inventory_digest({'actions': plan.get('actions'), 'owner': owner, 'operator': actor}) != plan.get('payload_hash'):
        raise ValueError('검토한 입력 내용이 변경되었습니다. 다시 검토해 주세요.')


def _inventory_result(data, plan, rows, *, replayed=False):
    keys = {(a['department_code'], a['item_id']) for a in plan['actions']}
    return {'count': len(rows), 'rows': [dict(r) for r in rows],
            'states': {key: inventory_snapshot(data, *key) for key in keys}, 'replayed': replayed}


def _inventory_saved_result(data, plan, batch_id):
    found = [r for r in data['_all_movements'] if safe_str(r.get('작업ID')) == safe_str(batch_id)]
    if not found:
        return None
    expected = plan['actions']
    if len(found) != len(expected):
        raise ValueError('일부 저장 결과만 확인되었습니다. 추가 저장 전에 MASTER가 확인해 주세요.')
    by_ordinal = {safe_str(r.get('작업행ID')): r for r in found}
    if len(by_ordinal) != len(found) or set(by_ordinal) != {str(i + 1) for i in range(len(expected))}:
        raise ValueError('저장된 작업의 행 식별정보가 일치하지 않습니다.')
    for index, action in enumerate(expected):
        row = by_ordinal[str(index + 1)]
        kind = action['kind']
        matches = {'부서코드': action['department_code'], '병원품목ID': action['item_id'],
                   '구분': {'usage': '사용', 'count': '실사', 'correct': '사용정정'}[kind],
                   '재고단위': action['expected_pack'][1], '적용일': action['effective_date'],
                   '적용일시': action['effective_at'], '작업해시': plan['payload_hash'],
                   '작업행수': str(len(expected)), '실처리자사번': plan['operator_id'], '처리자사번': plan['owner_id']}
        template = plan['rows'][index]
        matches.update({'이력ID': uuid.uuid5(uuid.NAMESPACE_URL, 'hismedi-inventory:' + safe_str(batch_id) + ':' + str(index + 1)).hex,
                        '재고처리버전': INVENTORY_LEDGER_VERSION, '비고': template.get('비고', ''),
                        '대상자사번': template.get('대상자사번', ''),
                        '처리전재고': template.get('처리전재고', ''), '처리후재고': template.get('처리후재고', '')})
        if kind in ('usage', 'correct'):
            matches['사용수량'] = str(action['quantity'])
        if kind == 'usage':
            matches['변동수량'] = str(-action['quantity'])
        elif kind == 'count':
            matches.update(실사목표=str(action['quantity']), 실사사유=action['reason'],
                           기준수령서명=template.get('기준수령서명', ''))
        else:
            matches.update(원사용ID=action['usage_id'], 개정번호=str(action['expected_revision'] + 1),
                           정정사유=action['reason'], 변동수량='0', 정정전수량=template.get('정정전수량', ''))
        if any(safe_str(row.get(field)) != safe_str(value) for field, value in matches.items()):
            raise ValueError('같은 작업ID의 저장 내용이 다르거나 변경되었습니다. 다시 저장하지 말고 MASTER가 확인해 주세요.')
    return _inventory_result(data, plan, [by_ordinal[str(i + 1)] for i in range(len(expected))], replayed=True)


def inventory_commit(user, plan, batch_id):
    """Append all rows and optional header cells in one RAW values batch."""
    with request_write_lock(), catalog_write_lock():
        principal = _inventory_principal(user)
        _inventory_plan_identity(principal, plan, batch_id)
        data = inventory_data(principal, fresh=True)
        _inventory_access(data, plan['actions'], existing=True)
        saved = _inventory_saved_result(data, plan, batch_id)
        if saved is not None:
            return saved
        reviewed = _inventory_make_plan(principal, plan['actions'], data, plan['prepared_at'])
        if reviewed['signature'] != plan['signature']:
            raise ValueError('검토 후 재고·사용량·권한이 변경되었습니다. 다시 검토해 주세요.')
        headers = list(data['headers']['movements'])
        updated = list(headers)
        operations = []
        for field in INVENTORY_EXTRA_HEADERS:
            if field not in updated:
                updated.append(field)
                operations.append({'range': f'{colref(len(updated))}1', 'values': [[field]]})
        start_row = max([1] + [int(r.get('_row', 1)) for r in data['_all_movements']]) + 1
        stamp = now()
        rows = []
        for index, template in enumerate(reviewed['rows']):
            row = {k: v for k, v in template.items() if not k.startswith('_')}
            row.update(이력ID=uuid.uuid5(uuid.NAMESPACE_URL, 'hismedi-inventory:' + safe_str(batch_id) + ':' + str(index + 1)).hex,
                       처리일시=stamp, 작업ID=safe_str(batch_id), 작업행ID=str(index + 1),
                       작업행수=str(len(reviewed['rows'])), 작업해시=reviewed['payload_hash'])
            row['_row'] = start_row + index
            rows.append(row)
        operations.append({'range': f'A{start_row}:{colref(len(updated))}{start_row + len(rows) - 1}',
                           'values': [[safe_str(row.get(field)) for field in updated] for row in rows]})
        # Recheck identity before the only value write. All validation precedes schema changes.
        last_principal = _inventory_principal(user)
        if last_principal['사번'] != principal['사번'] or last_principal.get('권한') != principal.get('권한'):
            raise PermissionError('저장 중 사용자 권한이 변경되었습니다.')
        if any(a['department_code'] not in set(_inventory_permissions(last_principal, fresh=True).values()) for a in reviewed['actions']):
            raise PermissionError('저장 중 부서 권한이 변경되었습니다.')
        sheet = ws('Hospital_Movement')
        if len(updated) > sheet.col_count:
            sheet.add_cols(len(updated) - sheet.col_count)
        required_rows = start_row + len(rows) - 1
        if required_rows > sheet.row_count:
            sheet.add_rows(required_rows - sheet.row_count)
        sheet.batch_update(operations, value_input_option='RAW')
        result_data = dict(data)
        result_data['movements'] = data['movements'] + rows
        result_data['_engine'] = _inventory_compile(data['stock'], data['requests'], result_data['movements'], data['items'])
        result = _inventory_result(result_data, reviewed, rows)
    refresh()
    return result


def inventory_reconcile(user, plan, batch_id):
    """Read-only recovery: return the complete matching result or None, never write."""
    with request_write_lock():
        principal = _inventory_principal(user)
        _inventory_plan_identity(principal, plan, batch_id)
        data = inventory_data(principal, fresh=True)
        _inventory_access(data, plan['actions'], existing=True)
        return _inventory_saved_result(data, plan, batch_id)


# Inventory UI fragment. Depends on the existing app and inventory backend helpers.

def _inventory_number_column(label, **kwargs):
    try:
        return st.column_config.NumberColumn(label, alignment='center', **kwargs)
    except TypeError:
        return st.column_config.NumberColumn(label, **kwargs)


def _inventory_text_column(label, **kwargs):
    try:
        return st.column_config.TextColumn(label, alignment='center', **kwargs)
    except TypeError:
        return st.column_config.TextColumn(label, **kwargs)


def _inventory_ui_key(prefix, user, department_code=None, item_id=None):
    identity = '|'.join((safe_str(st.session_state.get('employee_id')), safe_str(user.get('사번')),
                         safe_str(department_code) or 'all', safe_str(item_id) or 'all'))
    return prefix + '_' + hashlib.sha256(identity.encode()).hexdigest()[:12]


def _inventory_ui_state(key):
    state = st.session_state.setdefault(key, {})
    for field, default in (('epoch', 0), ('plan', None), ('draft', {}), ('tokens', {}),
                           ('error', ''), ('notice', '')):
        state.setdefault(field, default)
    return state


def _inventory_pending_key():
    return 'hm_inventory_pending_' + safe_str(st.session_state.get('employee_id'))


def _inventory_refresh_key():
    return 'hm_inventory_refresh_' + safe_str(st.session_state.get('employee_id'))


def _inventory_ui_complete(key, result):
    state = _inventory_ui_state(key)
    plan = state.get('plan') or {}
    count = result.get('count', len(plan.get('actions', [])))
    message = f'{count:,}건 저장 완료 · 사용내역과 재고에 반영했습니다.'
    if any(row.get('protected_by_later_count') for row in plan.get('preview', [])):
        message += ' 이후 확인한 실사 재고는 유지됩니다.'
    state.update(plan=None, draft={}, tokens={}, error='', notice='',
                 epoch=state['epoch'] + 1, result=result)
    for field in ('context', 'view_rows', 'ledger_data'):
        state.pop(field, None)
    st.session_state.pop(_inventory_pending_key(), None)
    st.session_state['hm_inventory_notice_' + safe_str(st.session_state.get('employee_id'))] = message
    st.session_state[_inventory_refresh_key()] = True
    refresh()


def _inventory_ui_commit(key, confirmation_key, user):
    """One explicit save is sufficient; validation remains in the ledger backend.

    confirmation_key is retained for old callers, but no checkbox is required.
    An uncertain transport response retains the exact plan and operation token.
    """
    state = _inventory_ui_state(key)
    if st.session_state.get(_inventory_pending_key()):
        state['error'] = '직전 저장의 등록 결과를 먼저 확인하세요.'
        return
    if not state.get('plan') or not state.get('batch_id'):
        state['error'] = '저장할 입력 내용을 다시 확인하세요.'
        return
    try:
        result = inventory_commit(user, state['plan'], state['batch_id'])
    except (ValueError, PermissionError) as exc:
        state['error'] = str(exc)
    except Exception:
        LOGGER.exception('Inventory save response could not be confirmed')
        state['error'] = ''
        st.session_state[_inventory_pending_key()] = {
            'state_key': key, 'batch_id': state['batch_id'], 'user': dict(user),
        }
    else:
        _inventory_ui_complete(key, result)


def _inventory_ui_reconcile(user):
    pending = st.session_state.get(_inventory_pending_key())
    if not pending:
        return
    state = _inventory_ui_state(pending['state_key'])
    try:
        result = inventory_reconcile(user, state['plan'], pending['batch_id'])
    except (ValueError, PermissionError) as exc:
        state['error'] = str(exc)
    except Exception:
        LOGGER.exception('Inventory result lookup failed')
        state['error'] = '등록 결과를 조회하지 못했습니다. 잠시 후 다시 확인하세요.'
    else:
        if result is not None:
            _inventory_ui_complete(pending['state_key'], result)
        else:
            # No second write: keep the original draft/token available for a later save.
            state.update(plan=None, error='', epoch=state['epoch'] + 1)
            state.pop('context', None)
            st.session_state.pop(_inventory_pending_key(), None)
            st.session_state['hm_inventory_info_' + safe_str(st.session_state.get('employee_id'))] = (
                '해당 저장 건은 등록되지 않았습니다. 입력값을 유지했으니 확인 후 다시 저장하세요.')
            refresh()


def _inventory_ui_gate(user, prefix):
    if st.session_state.pop(_inventory_refresh_key(), False):
        st.rerun()
    pending = st.session_state.get(_inventory_pending_key())
    if not pending:
        identity = safe_str(st.session_state.get('employee_id'))
        notice = st.session_state.pop('hm_inventory_notice_' + identity, '')
        information = st.session_state.pop('hm_inventory_info_' + identity, '')
        if notice:
            st.success(notice)
        if information:
            st.info(information)
        return False
    state = _inventory_ui_state(pending['state_key'])
    st.warning('직전 재고 저장의 응답을 확인하지 못했습니다. 등록 결과를 확인한 뒤 계속할 수 있습니다.')
    if state.get('error'):
        st.error(state['error'])
    st.button('등록 결과 확인', key=prefix + '_reconcile', type='primary',
              on_click=_inventory_ui_reconcile, args=(user,))
    return True


def _inventory_ui_back(key):
    state = _inventory_ui_state(key)
    state['plan'] = None
    state['error'] = ''
    state['epoch'] += 1


def _inventory_ui_reload(key):
    # Refreshing another view must also invalidate this view's displayed snapshot.
    for candidate in (key, key + '_entry', key + '_usage', key + '_count', key + '_add'):
        if candidate in st.session_state:
            state = _inventory_ui_state(candidate)
            state.update(plan=None, error='', epoch=state['epoch'] + 1)
            state.pop('context', None)
    refresh()


def _inventory_ui_day(value, fallback=None):
    from datetime import date
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = safe_str(value)[:10]
    return date.fromisoformat(text) if text else (fallback or date.fromisoformat(now()[:10]))


def _inventory_quantity(value, *, allow_zero=False):
    import math
    if value is None or value is pd.NA or isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, bool):
        raise ValueError('수량은 정수로 입력하세요.')
    if isinstance(value, (int, float)):
        if not math.isfinite(value) or int(value) != value:
            raise ValueError('수량은 정수로 입력하세요.')
        amount = int(value)
    else:
        text = safe_str(value)
        if not text:
            return None
        if not re.fullmatch(r'(?:0|[1-9]\d*|[1-9]\d{0,2}(?:,\d{3})+)', text):
            raise ValueError('수량은 정수로 입력하세요.')
        amount = int(text.replace(',', ''))
    if amount < (0 if allow_zero else 1) or amount > 100000000:
        raise ValueError('수량은 ' + ('0' if allow_zero else '1') + '부터 100,000,000까지 입력하세요.')
    return amount


def _inventory_set_plan(key, user, actions):
    if st.session_state.get(_inventory_pending_key()):
        raise ValueError('직전 저장의 등록 결과를 먼저 확인하세요.')
    if not actions:
        raise ValueError('처리할 품목의 수량을 입력하세요. 빈칸인 행은 저장하지 않습니다.')
    state = _inventory_ui_state(key)
    plan = inventory_prepare(user, actions)
    fingerprint = hashlib.sha256(json.dumps(actions, ensure_ascii=False, sort_keys=True,
                                           separators=(',', ':'), default=str).encode()).hexdigest()
    state['batch_id'] = state['tokens'].setdefault(fingerprint, uuid.uuid4().hex)
    state['plan'] = plan
    state['error'] = ''
    state['notice'] = ''


def _inventory_plan_panel(user, key, items):
    # Compatibility path for previously opened views: no secondary review table/dialog.
    state = _inventory_ui_state(key)
    if state.get('error'):
        st.error(state['error'])
    if state.get('plan'):
        st.button('변경 저장', key=key + '_legacy_save', type='primary',
                  on_click=_inventory_ui_commit, args=(key, None, user))


def _inventory_view_rows(data, items, department_code=None):
    today = _inventory_ui_day(now())
    allowed = data['allowed_departments']
    names = {code: name for name, code in allowed.items()}
    codes = {department_code} if department_code else set(names)
    lookup = {safe_str(item.get('병원품목ID')): item for item in items}
    period = inventory_period(data, str(today.replace(day=1)), str(today),
                              department_codes=codes, item_ids=set(lookup))
    monthly = {(row['department_code'], row['item_id']): row for row in period}
    keys = [(department_code, item_id) for item_id in lookup] if department_code else sorted(
        (code, item_id) for code, item_id in data.get('states', {}) if code in codes and item_id in lookup
    )
    output = []
    for code, item_id in keys:
        item = lookup[item_id]
        snapshot = inventory_snapshot(data, code, item_id)
        month = monthly.get((code, item_id), {})
        quantity = snapshot.get('quantity')
        known = bool(snapshot.get('known'))
        warnings = list(snapshot.get('warnings') or [])
        if snapshot.get('computed_quantity', 0) < 0:
            status = '재고 확인 필요'
        elif not known:
            status = '미확인'
        elif quantity == 0:
            status = '확인된 0'
        else:
            status = '보유'
        if warnings:
            status += ' · 확인 필요'
        output.append({
            '_item': item, '_snapshot': snapshot, '_department_code': code, '_item_id': item_id,
            '부서': names.get(code, code), '품명': safe_str(item.get('관리품명')),
            '규격': safe_str(item.get('관리규격')), '기준단위': snapshot.get('unit', ''),
            '이번달 수령': month.get('received', 0), '이번달 사용': month.get('used', 0),
            '현재고': quantity if known else None,
            '최근 재고확인': safe_str(snapshot.get('last_count_at')).replace('T', ' ')[:16],
            '상태': status,
        })
    return output


def _inventory_status_frame(rows, key):
    fields = ['부서', '품명', '규격', '기준단위', '이번달 수령', '이번달 사용', '현재고', '최근 재고확인', '상태']
    frame = pd.DataFrame([{field: row.get(field) for field in fields} for row in rows], columns=fields)
    config = {'품명': st.column_config.TextColumn('품명', width=390),
              '규격': st.column_config.TextColumn('규격', width=125),
              '기준단위': _inventory_text_column('기준단위', width=65)}
    for field in ('이번달 수령', '이번달 사용', '현재고'):
        frame[field] = pd.array(frame[field], dtype='Int64')
        config[field] = _inventory_number_column(field, format='%d', width=100)
    return st.dataframe(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(frame)),
                        row_height=32, column_config=config, key=key)


def _inventory_entry_panel(user, data, rows, kind, key, *, date_default=None, context=None):
    state = _inventory_ui_state(key)
    rows, displayed_data = _inventory_inline_context(
        key, rows, data, [kind, context if context is not None else
                         [(row['_department_code'], row['_item_id']) for row in rows]])
    if not rows:
        st.info('현재 조건에 해당하는 품목이 없습니다.')
        return
    usage = kind in ('combined', 'usage')
    count = kind in ('combined', 'count')
    today = _inventory_ui_day(now())
    input_columns = (['이번 사용량'] if usage else []) + (['실측수량'] if count else [])
    fields = ['부서', '품명', '규격', '기준단위', '현재고', '입력단위'] + input_columns
    if count:
        fields.append('실사사유')
    fields += ['비고', '이번달 수령', '이번달 사용', '포장환산', '최근 재고확인', '확인사항']
    values, units = [], set()
    for row in rows:
        snapshot = row['_snapshot']
        pack = snapshot.get('pack')
        marker = _inventory_inline_row_key(row)
        previous = state['draft'].get(marker, {})
        # A changed pack factor must never reinterpret a retained package quantity.
        if previous.get('pack') and list(previous['pack']) != list(pack or []):
            previous = {'memo': previous.get('memo', '')}
            state['draft'][marker] = previous
            state['notice'] = '포장단위가 변경된 품목의 수량을 비웠습니다. 해당 행의 수량을 다시 입력하세요.'
        if pack:
            units.update([safe_str(pack[0]), safe_str(pack[1])])
        unit = safe_str(previous.get('unit')) or safe_str(snapshot.get('unit'))
        units.add(unit)
        record = {field: row.get(field) for field in fields}
        record.update({'입력단위': unit, '이번 사용량': previous.get('usage'), '실측수량': previous.get('count'),
                       '실사사유': previous.get('reason', ''), '비고': previous.get('memo', ''),
                       '포장환산': f'1 {pack[0]} = {pack[2]:,} {pack[1]}' if pack else '단위 확인 필요',
                       '확인사항': ' / '.join(map(str, snapshot.get('warnings') or [])) or row.get('상태', '')})
        values.append({field: record.get(field) for field in fields})
    frame = pd.DataFrame(values, columns=fields)
    numeric = ['현재고', '이번달 수령', '이번달 사용'] + input_columns
    for field in numeric:
        frame[field] = pd.array(frame[field], dtype='Float64' if field in input_columns else 'Int64')
    config = {'부서': _inventory_text_column('부서', width=100),
              '품명': st.column_config.TextColumn('품명', width=390),
              '규격': st.column_config.TextColumn('규격', width=125),
              '기준단위': _inventory_text_column('기준단위', width=65),
              '입력단위': st.column_config.SelectboxColumn('입력단위', options=sorted(units - {''}), width=85,
                  help='이번 사용량과 실측수량의 단위입니다. 각 품목의 기준단위 또는 포장단위를 선택하세요.'),
              '실사사유': st.column_config.SelectboxColumn('실사사유', options=[''] + list(INVENTORY_COUNT_REASONS), width=135,
                  help='차이를 사용누락으로 기록하면 사용량에 한 번만 반영합니다. 최초 확인·수량 일치는 자동 판별합니다.'),
              '비고': st.column_config.TextColumn('비고', width=180, max_chars=1000),
              '포장환산': _inventory_text_column('포장환산', width=150),
              '최근 재고확인': _inventory_text_column('최근 재고확인', width=145),
              '확인사항': st.column_config.TextColumn('확인사항', width=250)}
    for field in numeric:
        options = {'format': '%d', 'width': 100}
        if field in input_columns:
            options.update(min_value=1 if field == '이번 사용량' else 0, max_value=100000000, step=1,
                           help='빈칸은 저장하지 않습니다.' + (' 0은 실제 재고가 없음을 확인한 값입니다.' if field == '실측수량' else ' 이번에 추가로 사용한 수량입니다.'))
        config[field] = _inventory_number_column(field, **options)
    editable = set(input_columns + ['입력단위', '비고'] + (['실사사유'] if count else []))
    if state.get('notice'):
        st.info(state.pop('notice'))
    with st.form(key + '_form_' + str(state['epoch'])):
        a, b = st.columns([1, 4], vertical_alignment='bottom')
        operation_day = a.date_input('적용일', value=_inventory_ui_day(state.get('effective_date'), date_default or today),
                                     max_value=today, key=key + '_date_' + str(state['epoch']))
        b.caption('수량을 입력한 행만 저장합니다. 한 행은 사용량 또는 실측수량 중 하나만 입력하세요.' if kind == 'combined'
                  else ('이번에 추가할 사용량을 입력하세요. 빈칸은 그대로 둡니다.' if usage else '실제로 센 잔량을 입력하세요. 빈칸은 미입력, 0은 재고 없음입니다.'))
        edited = st.data_editor(frame, hide_index=True, use_container_width=True, num_rows='fixed',
                               height=hm_grid_height(len(frame)), row_height=32, column_config=config,
                               disabled=[column for column in frame.columns if column not in editable],
                               key=key + '_editor_' + str(state['epoch']))
        submitted = st.form_submit_button('변경 저장', type='primary',
                                         disabled=bool(st.session_state.get('preview_user')))
    if submitted:
        state['effective_date'] = str(operation_day)
        entered = edited.to_dict('records')
        if len(entered) == len(rows):
            for row, value in zip(rows, entered):
                state['draft'][_inventory_inline_row_key(row)] = {
                    'usage': value.get('이번 사용량'), 'count': value.get('실측수량'),
                    'unit': safe_str(value.get('입력단위')), 'reason': safe_str(value.get('실사사유')),
                    'memo': safe_str(value.get('비고')), 'pack': row['_snapshot'].get('pack')}
        state['error'] = ''
        try:
            actions = _inventory_entry_actions(rows, entered, operation_day, kind, displayed_data)
        except (ValueError, PermissionError) as exc:
            state['error'] = str(exc)
        else:
            _inventory_inline_save(user, key, actions)
        if state.get('error'):
            # Retain exact drafts with a new widget identity, not an alternating edit delta.
            state['epoch'] += 1
            st.rerun()
    if state.get('error'):
        st.error(state['error'])


def _inventory_movement_history(data, department_code=None, item_id=None, *, start=None, end=None,
                                department_codes=None, item_ids=None, key='inventory_movement'):
    start_text, end_text = safe_str(start)[:10], safe_str(end)[:10]
    codes = {department_code} if department_code else set(department_codes) if department_codes is not None else set(data['allowed_departments'].values())
    allowed_ids = {item_id} if item_id else set(item_ids) if item_ids is not None else {r['병원품목ID'] for r in data['items']}
    lookup = {r['병원품목ID']: r for r in data['items']}
    names = {code: name for name, code in data['allowed_departments'].items()}
    employee_names = {safe_str(r.get('사번')): safe_str(r.get('이름')) for r in employees()[1]}
    records = []
    def quantity(value):
        text = safe_str(value).replace(',', '')
        return int(text) if text else None
    def common(row, day):
        iid, dc = row.get('병원품목ID'), row.get('부서코드')
        item = lookup.get(iid, {})
        return {'적용일': day or '일자 미등록', '부서': names.get(dc, dc),
                '품명': item.get('관리품명', iid), '규격': item.get('관리규격', '')}
    for row in data.get('movements', []):
        if row.get('부서코드') not in codes or row.get('병원품목ID') not in allowed_ids:
            continue
        day = safe_str(row.get('적용일') or row.get('처리일시'))[:10]
        if start_text and day < start_text or end_text and day > end_text:
            continue
        correction = row.get('구분') == '사용정정'
        actor = row.get('실처리자사번') or row.get('처리자사번', '')
        target = row.get('실사목표') or (row.get('처리후재고') if row.get('구분') in ('실사', '초기재고') else '')
        records.append({**common(row, day), '내용': row.get('구분', ''), '재고변동': quantity(row.get('변동수량')) or 0,
                        '단위': row.get('재고단위', ''),
                        '정정 전 사용량': quantity(row.get('정정전수량')) if correction else None,
                        '정정 후 사용량': quantity(row.get('사용수량')) if correction else None,
                        '실측수량': quantity(target), '사유': row.get('정정사유') or row.get('실사사유', ''),
                        '처리자': employee_names.get(actor, actor), '대상직원': employee_names.get(row.get('대상자사번'), row.get('대상자사번', '')),
                        '기록일시': safe_str(row.get('처리일시')).replace('T', ' ')[:19], '비고': row.get('비고', '')})
    for row in data.get('requests', []):
        if row.get('부서코드') not in codes or row.get('병원품목ID') not in allowed_ids or row.get('처리상태') != '수령완료':
            continue
        day = safe_str(row.get('수령일'))[:10]
        if day and (start_text and day < start_text or end_text and day > end_text):
            continue
        amount = posint(row.get('출고수량') or row.get('신청수량')) * posint(row.get('환산수량') or '1')
        actor = row.get('수령자', '')
        records.append({**common(row, day), '내용': '수령', '재고변동': amount,
                        '단위': row.get('재고기준단위', ''), '정정 전 사용량': None, '정정 후 사용량': None,
                        '실측수량': None, '사유': '', '처리자': employee_names.get(actor, actor), '대상직원': '',
                        '기록일시': safe_str(row.get('수령일')).replace('T', ' ')[:19], '비고': row.get('비고', '')})
    if not records:
        st.info('조회 기간의 수령·재고 변동 기록이 없습니다.')
        return
    records.sort(key=lambda row: row['기록일시'], reverse=True)
    frame = pd.DataFrame(records)
    config = {'품명': st.column_config.TextColumn('품명', width=390),
              '규격': st.column_config.TextColumn('규격', width=125),
              '단위': _inventory_text_column('단위', width=65)}
    for field in ('재고변동', '정정 전 사용량', '정정 후 사용량', '실측수량'):
        frame[field] = pd.array(frame[field], dtype='Int64')
        config[field] = _inventory_number_column(field, format='%d', width=110)
    st.caption('정정 전·후 기록을 보존합니다. 실사 이후의 현재고를 유지한 정정은 재고변동이 0일 수 있습니다.')
    st.dataframe(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(frame)),
                 row_height=32, column_config=config, key=key + '_history')


def render_usage_history(user, department_code=None, item_id=None, *, date_from=None, date_to=None,
                         prefix='usage_history', data=None, department_codes=None, item_ids=None,
                         show_reload=True):
    key = _inventory_ui_key(prefix + '_inline', user, department_code, item_id)
    if _inventory_ui_gate(user, key):
        return
    state = _inventory_ui_state(key)
    data = data if data is not None else inventory_data(user)
    allowed = set(data['allowed_departments'].values())
    codes = ({department_code} if department_code else set(department_codes) if department_codes is not None else allowed)
    if not codes <= allowed:
        raise PermissionError('사용내역을 조회할 부서 권한이 없습니다.')
    today = _inventory_ui_day(now())
    start, end = _inventory_ui_day(date_from, today.replace(day=1)), _inventory_ui_day(date_to, today)
    if start > end:
        st.warning('조회 시작일과 종료일을 확인하세요.')
        return
    lookup = {safe_str(item.get('병원품목ID')): item for item in data['items']}
    requested_ids = ({item_id} if item_id else set(item_ids) if item_ids is not None else set(lookup))
    records = [dict(record) for record in inventory_usage_records(data, start=str(start), end=str(end))
               if record['department_code'] in codes and record['item_id'] in requested_ids]
    for record in records:
        record['_snapshot'] = inventory_snapshot(data, record['department_code'], record['item_id'])
    records, displayed_data = _inventory_inline_context(key, records, data,
        ['history', str(start), str(end), sorted(codes), sorted(requested_ids)])
    if show_reload:
        st.button('새로고침', key=key + '_reload', on_click=_inventory_ui_reload, args=(key,))
    if not records:
        st.info('조회 기간에 기록된 사용량이 없습니다.')
        return
    lookup = {safe_str(item.get('병원품목ID')): item for item in displayed_data['items']}
    names = {code: name for name, code in displayed_data['allowed_departments'].items()}
    employee_names = {safe_str(row.get('사번')): safe_str(row.get('이름')) for row in employees()[1]}
    fields = ['사용일', '부서', '품명', '규격', '단위', '사용량', '수정 사용량', '정정 사유',
              '수정 가능', '입력방법', '입력자', '마지막 정정', '비고', '정정 안내']
    display = []
    for record in records:
        item = lookup.get(record['item_id'], {})
        actor = safe_str(record.get('actor_id'))
        draft = state['draft'].get(record['usage_id'], {})
        display.append({'사용일': record['effective_date'], '부서': names.get(record['department_code'], record['department_code']),
            '품명': item.get('관리품명', record['item_id']), '규격': item.get('관리규격', ''),
            '단위': record['unit'], '사용량': record['quantity'], '수정 사용량': draft.get('quantity'),
            '정정 사유': draft.get('reason', ''),
            '수정 가능': '가능' if record.get('can_correct') else '실사 산정' if record.get('source') == 'estimated' else 'MASTER만',
            '입력방법': '실사 확인 사용' if record.get('source') == 'estimated' else '직접 입력',
            '입력자': employee_names.get(actor, actor),
            '마지막 정정': safe_str(record.get('corrected_at')).replace('T', ' ')[:19],
            '비고': record.get('memo', ''), '정정 안내': record.get('correction_hint', '')})
    frame = pd.DataFrame(display, columns=fields)
    frame['사용량'] = pd.array(frame['사용량'], dtype='Int64')
    frame['수정 사용량'] = pd.array(frame['수정 사용량'], dtype='Float64')
    config = {'품명': st.column_config.TextColumn('품명', width=390),
              '규격': st.column_config.TextColumn('규격', width=120),
              '사용일': _inventory_text_column('사용일', width=100),
              '부서': _inventory_text_column('부서', width=95),
              '단위': _inventory_text_column('단위', width=60),
              '사용량': _inventory_number_column('사용량', format='%d', width=85),
              '수정 사용량': _inventory_number_column('수정 사용량', min_value=0, max_value=100000000,
                  step=1, format='%d', width=110, help='새로운 총 사용량을 입력합니다. 빈칸은 유지, 0은 잘못 입력한 사용을 취소합니다.'),
              '정정 사유': st.column_config.TextColumn('정정 사유', width=210, max_chars=300),
              '수정 가능': _inventory_text_column('수정 가능', width=95),
              '정정 안내': st.column_config.TextColumn('정정 안내', width=300)}
    if not any(record.get('can_correct') and record.get('source') != 'estimated' for record in records):
        readonly = frame.drop(columns=['수정 사용량', '정정 사유'])
        st.dataframe(readonly, hide_index=True, use_container_width=True, height=hm_grid_height(len(readonly)),
                     row_height=32, column_config=config, key=key + '_readonly_' + str(state['epoch']))
        return
    st.caption('수정 사용량과 사유를 입력한 행만 저장합니다. 원사용일은 유지되며 통계와 재고가 함께 갱신됩니다.')
    with st.form(key + '_form_' + str(state['epoch'])):
        edited = st.data_editor(frame, hide_index=True, use_container_width=True, num_rows='fixed',
            height=hm_grid_height(len(frame)), row_height=32, column_config=config,
            disabled=[field for field in fields if field not in ('수정 사용량', '정정 사유')],
            key=key + '_editor_' + str(state['epoch']))
        submitted = st.form_submit_button('변경 저장', type='primary',
                                         disabled=bool(st.session_state.get('preview_user')))
    if submitted:
        entered = edited.to_dict('records')
        if len(entered) == len(records):
            for record, value in zip(records, entered):
                state['draft'][record['usage_id']] = {'quantity': value.get('수정 사용량'),
                                                    'reason': safe_str(value.get('정정 사유'))}
        state['error'] = ''
        try:
            actions = _inventory_correction_actions(records, entered)
        except (ValueError, PermissionError) as exc:
            state['error'] = str(exc)
        else:
            _inventory_inline_save(user, key, actions)
        if state.get('error'):
            state['epoch'] += 1
            st.rerun()
    if state.get('error'):
        st.error(state['error'])


def render_inventory_hub(user, items, department_name=None, department_code=None, prefix='inventory',
                          *, positive_only=False, data=None):
    key = _inventory_ui_key(prefix + '_inline', user, department_code)
    if _inventory_ui_gate(user, key):
        return
    try:
        data = data if data is not None else inventory_data(user)
        if department_code is not None and department_code not in set(data['allowed_departments'].values()):
            raise PermissionError('현재 업무부서의 재고를 조회할 권한이 없습니다.')
        rows = _inventory_view_rows(data, items, department_code)
    except (ValueError, PermissionError) as exc:
        st.error(str(exc))
        return
    except Exception:
        LOGGER.exception('Inventory overview read failed')
        st.error('재고 정보를 불러오지 못했습니다. 다시 확인해 주세요.')
        return
    if positive_only:
        st.session_state[key + '_mode'] = '재고·입력'
        st.session_state[key + '_filter'] = '현재고 있는 품목'
    a, b, c = st.columns([2.6, 1.8, .7], vertical_alignment='bottom')
    with a:
        mode = hm_view('재고 화면', ['재고·입력', '사용내역 수정', '수령·변동내역'], key=key + '_mode')
    today = _inventory_ui_day(now())
    if mode == '재고·입력':
        choice = b.selectbox('재고 표시', ['전체 품목', '현재고 있는 품목', '미확인·0개', '확인 필요'], key=key + '_filter')
    else:
        dates = b.date_input('조회 기간', value=(today.replace(day=1), today), max_value=today, key=key + '_dates')
    c.button('새로고침', key=key + '_reload', on_click=_inventory_ui_reload, args=(key,))
    if mode == '재고·입력':
        if choice == '현재고 있는 품목':
            rows = [row for row in rows if row['현재고'] is not None and row['현재고'] > 0]
        elif choice == '미확인·0개':
            rows = [row for row in rows if row['현재고'] in (None, 0)]
        elif choice == '확인 필요':
            rows = [row for row in rows if row['_snapshot'].get('computed_quantity', 0) < 0 or row['_snapshot'].get('warnings')]
        _inventory_entry_panel(user, data, rows, 'combined', key + '_entry',
                               context=[choice, [row['병원품목ID'] for row in items]])
        return
    if not isinstance(dates, (tuple, list)) or len(dates) != 2:
        st.info('조회 시작일과 종료일을 선택하세요.')
        return
    start, end = map(str, dates)
    ids = {row['병원품목ID'] for row in items}
    if mode == '사용내역 수정':
        render_usage_history(user, department_code, date_from=start, date_to=end, item_ids=ids,
                             prefix=prefix + '_history', data=data, show_reload=False)
    else:
        _inventory_movement_history(data, department_code, start=start, end=end, item_ids=ids, key=key)


def render_inventory(user, preselected=None, selected_department=None):
    dependencies = department_options(user)
    if not dependencies:
        st.warning('배정된 부서가 없습니다.')
        return
    department = selected_department if selected_department in dependencies else st.selectbox(
        '업무부서', list(dependencies), key='inventory_compat_department_' + safe_str(user.get('사번')))
    items = [preselected] if preselected is not None else catalog()[1]
    prefix = 'inventory_compat_' + (safe_str(preselected.get('병원품목ID')) if preselected else 'all')
    render_inventory_hub(user, items, department, dependencies[department], prefix=prefix)


def stock_popup(user, item, dept):
    # Older callers remain functional, but this is now an ordinary inline view.
    render_inventory(user, preselected=item, selected_department=dept)


def open_held_inventory():
    st.session_state['hm_action'] = '사용·재고'
    st.session_state['hm_inventory_positive_only'] = True
    st.session_state['hm_scope'] = '전체 품목'
    st.session_state['hm_query'] = ''
    st.session_state['hm_major'] = '전체'
    st.session_state['hm_middle'] = '전체'
    st.session_state['hm_active_mode'] = '전체'


def render_workspace_header(user):
    _,items = catalog()
    deps = _inventory_permissions(user)
    selected = st.session_state.get('hm_dept','전체')
    codes = {deps[selected]} if selected in deps else set(deps.values())
    label = selected if selected in deps else '전체 부서'
    _,requests = load_requests()
    _,stocks = load_inventory()
    req = [r for r in requests if r.get('부서코드') in codes]
    balances = stock_totals([r for r in stocks if r.get('부서코드') in codes], req,
                            [r for r in movement_rows()[1] if r.get('부서코드') in codes])
    held = {iid for (dc,iid), qty in balances.items() if qty > 0}
    head,a,b,c,d = st.columns([3.3,1,1,1,1.4],vertical_alignment='center',gap='small')
    head.markdown('### HISMEDI 물품관리')
    centered_metric(a,'등록 품목',f'{len(items):,}종')
    centered_metric(b,'신청 대기',f"{sum(r.get('처리상태')=='신청' for r in req):,}건")
    centered_metric(c,'수령 대기',f"{sum(r.get('처리상태') in ('승인','출고') for r in req):,}건")
    with d:
        with st.container(key='hm_inventory_metric'):
            st.markdown('<div style="text-align:center;font-size:.82rem">'+escape(label)+' 보유품목</div>',unsafe_allow_html=True)
            st.button(f'{len(held):,}종',key='hm_held_inventory_open',on_click=open_held_inventory,
                      use_container_width=True,help='앱에 현재고가 1개 이상 기록된 품목의 종류 수입니다. 눌러서 목록을 확인하세요.')
    st.markdown('<style>.st-key-hm_inventory_metric button{border-color:transparent;background:transparent;min-height:1.8rem;padding:0}.st-key-hm_inventory_metric button p{font-size:1.3rem;font-weight:700}.st-key-hm_inventory_metric button:hover{border-color:#bd3649;background:#fff5f6}</style>',unsafe_allow_html=True)


def render_workspace(user):
    notice = st.session_state.pop('hm_notice', None)
    if notice:
        st.toast(notice, icon='✅')
    master = can_view_purchase_price(user)
    identity = (user['사번'], master, st.session_state.get('hm_acting_dept') if user['사번'] != st.session_state.get('employee_id') else None)
    if st.session_state.get('hm_workspace_identity') != identity:
        for key in ('hm_action','hm_scope','hm_dept','hm_query','hm_major','hm_middle','hm_active_mode'):
            st.session_state.pop(key, None)
        st.session_state['hm_workspace_identity'] = identity
    aliases = {'품목상세':'품목관리' if master else '품목조회', '승인':'신청·처리', '수령확인':'신청·처리', '재고조사':'사용·재고'}
    if st.session_state.get('hm_action') in aliases:
        st.session_state['hm_action'] = aliases[st.session_state['hm_action']]
    actions = ['품목관리','신청','신청·처리','사용·재고','신규등록'] if master else ['품목조회','신청','신청·처리','사용·재고']
    active_deps = department_options(user)
    deps = _inventory_permissions(user) if st.session_state.get('hm_action') == '사용·재고' else active_deps
    if not deps:
        st.warning('담당부서를 확인해 주세요.')
        return
    names = (['전체'] if master else []) + list(deps)
    default = '전체' if master else (st.session_state.get('hm_acting_dept') if user['사번'] != st.session_state.get('employee_id') else user.get('소속부서'))
    if st.session_state.get('hm_dept') not in names:
        st.session_state['hm_dept'] = default if default in names else names[0]
    render_workspace_header(user)
    with st.container(key='hm_toolbar'):
        action = hm_view('업무 선택', actions, 'hm_action', default='품목관리' if master else '신청')
    # Switching the task may add historical inactive departments for inventory.
    deps = _inventory_permissions(user) if action == '사용·재고' else active_deps
    names = (['전체'] if master else []) + list(deps)
    if st.session_state.get('hm_dept') not in names:
        st.session_state['hm_dept'] = default if default in names else names[0]
    if action == '신규등록':
        render_registration_body()
        return
    headers,items = catalog()
    a,b,c,d,e,f = st.columns([1.15,2.8,1.35,1.05,1.05,.8],gap='small',vertical_alignment='bottom')
    dept = a.selectbox('업무부서',names,key='hm_dept')
    query = b.text_input('품목검색',placeholder='품명 · 규격 · 코드 · 구입처',key='hm_query')
    scope_options = ['전체 품목','담당부서 사용품목']
    if st.session_state.get('hm_scope') not in scope_options:
        st.session_state['hm_scope'] = '전체 품목' if master else '담당부서 사용품목'
    scope = c.selectbox('품목 범위',scope_options,key='hm_scope',disabled=action=='신청·처리')
    majors = ['전체'] + sorted({r.get('대분류') for r in items if r.get('대분류')})
    if st.session_state.get('hm_major') not in majors:
        st.session_state['hm_major'] = '전체'
    major = d.selectbox('대분류',majors,key='hm_major')
    middles = ['전체'] + sorted({r.get('중분류') for r in items if r.get('중분류') and (major=='전체' or r.get('대분류')==major)})
    if st.session_state.get('hm_middle') not in middles:
        st.session_state['hm_middle'] = '전체'
    middle = e.selectbox('중분류',middles,key='hm_middle')
    if st.session_state.get('hm_active_mode') not in ('사용품목','전체'):
        st.session_state['hm_active_mode'] = '전체' if master else '사용품목'
    enabled = f.selectbox('사용', ['사용품목','전체'],key='hm_active_mode',disabled=action=='신청·처리')
    pool = search_items(items,query,only_active=enabled=='사용품목' if action!='신청·처리' else False,limit=1000000)
    if major != '전체':
        pool = [r for r in pool if r.get('대분류')==major]
    if middle != '전체':
        pool = [r for r in pool if r.get('중분류')==middle]
    if scope == '담당부서 사용품목' and action != '신청·처리':
        _,dept_rows = departments()
        target_names = set(deps) if dept=='전체' else {dept}
        groups = {r.get('그룹명') for r in dept_rows if r.get('부서명') in target_names and r.get('그룹명')}
        pool = [r for r in pool if item_used_in(r,target_names,groups)]
    prefix = 'hm_main_'+hashlib.sha256(repr((identity,dept)).encode()).hexdigest()[:12]
    if action in ('품목관리','품목조회'):
        render_catalog_grid(user,pool,prefix=prefix+'_catalog',headers=headers)
    elif action == '신청':
        render_request_table(user,pool,dept,deps.get(dept),prefix=prefix+'_request')
    elif action == '신청·처리':
        render_requests(user,department_code=deps.get(dept),allowed_item_ids={r['병원품목ID'] for r in pool},context=prefix+'_process',compact=True)
    elif action == '사용·재고':
        render_inventory_hub(user,pool,dept,deps.get(dept),prefix=prefix+'_inventory',
                             positive_only=bool(st.session_state.pop('hm_inventory_positive_only',False)))


def inventory_statistics_records(data, start, end, department_codes, *, combine_items=False):
    """Produce price-free report rows, preserving unknown opening/closing values."""
    rows=inventory_period(data,start,end,department_codes=department_codes)
    items={r['병원품목ID']:r for r in data['items']}
    names={code:name for name,code in data['allowed_departments'].items()}
    tracked={(r.get('부서코드'),r.get('병원품목ID')) for r in data['stock']+data['movements']}
    tracked.update((r.get('부서코드'),r.get('병원품목ID')) for r in data['requests'] if r.get('처리상태')=='수령완료')
    output=[]
    for row in rows:
        iid=row['item'];dc=row['dept'];item=items.get(iid,{})
        if (dc,iid) not in tracked:continue
        values={'_item_id':iid,'_department_code':dc,'부서':names.get(dc,dc),
                '품명':item.get('관리품명',iid),'규격':item.get('관리규격',''),'단위':row.get('unit',''),
                '기간 시작 재고':row.get('opening'),'수령량':row.get('received',0),
                '사용량':row.get('used',0),'실사 확인 사용':row.get('estimated_used',0),
                '기타 조정':row.get('adjustment',0),'기간 종료 재고':row.get('closing'),
                '오늘 현재고':row.get('current'),'최근 실사':date_only(row.get('last_count_at','')),
                '_warnings':list(row.get('warnings') or [])}
        output.append(values)
    if not combine_items:return output
    grouped={}
    amount_fields=['기간 시작 재고','수령량','사용량','실사 확인 사용','기타 조정','기간 종료 재고','오늘 현재고']
    for row in output:
        key=(row['_item_id'],row['단위'])
        if key not in grouped:
            grouped[key]={**row,'_department_code':None,'부서':'전체',
                          '_warnings':list(row['_warnings'])}
        else:
            target=grouped[key]
            for field in amount_fields:
                target[field]=None if target[field] is None or row[field] is None else target[field]+row[field]
            target['최근 실사']=max(target['최근 실사'],row['최근 실사'])
            target['_warnings'].extend(row['_warnings'])
    return list(grouped.values())


def request_statistics_records(data, start, end, department_codes, *, combine_items=False):
    """Request/cancellation history is kept separate from consumption balances."""
    agg=defaultdict(lambda:[0,0,0])
    allowed=set(department_codes)
    for row in data['requests']:
        if row.get('부서코드') not in allowed:continue
        key=(row['부서코드'],row['병원품목ID'])
        factor=posint(row.get('환산수량') or '1')
        if start<=date_only(row.get('신청일',''))<=end:
            index=1 if row.get('처리상태')==REQUEST_CANCEL_STATUS else 0
            agg[key][index]+=posint(row.get('신청수량'))*factor
        if row.get('처리상태')=='수령완료' and start<=date_only(row.get('수령일',''))<=end:
            agg[key][2]+=posint(row.get('출고수량') or row.get('신청수량'))*factor
    items={r['병원품목ID']:r for r in data['items']}
    names={code:name for name,code in data['allowed_departments'].items()}
    output=[]
    for (dc,iid),quantities in sorted(agg.items()):
        item=items.get(iid,{})
        try:unit=pack_details(item)[1]
        except ValueError:unit=item.get('재고기준단위') or item.get('관리단위','')
        output.append({'_item_id':iid,'_department_code':dc,'부서':names.get(dc,dc),
                       '품명':item.get('관리품명',iid),'규격':item.get('관리규격',''),'단위':unit,
                       '신청량':quantities[0],'취소량':quantities[1],'수령량':quantities[2]})
    if not combine_items:return output
    grouped={}
    for row in output:
        key=(row['_item_id'],row['단위'])
        if key not in grouped:grouped[key]={**row,'_department_code':None,'부서':'전체'}
        else:
            for field in ('신청량','취소량','수령량'):grouped[key][field]+=row[field]
    return list(grouped.values())


def statistics_usage_popup(user, department_code, item_id, start, end):
    render_usage_history(user, department_code, item_id, date_from=start, date_to=end, prefix='hm_stats_compat')


def render_statistics(user):
    st.subheader('물품 통계')
    deps = _inventory_permissions(user)
    if not deps:
        st.info('담당부서가 없습니다.')
        return
    identity = (user['사번'], safe_str(user.get('권한')), st.session_state.get('hm_acting_dept'))
    if st.session_state.get('hm_stats_identity') != identity:
        # Pending save state can belong to this screen. Never remove its plan/token
        # when an acting user switches; reconciliation still needs the original.
        for key in ('hm_stats_department', 'hm_stats_period', 'hm_stats_dates',
                    'hm_stats_grouping', 'hm_stats_view', 'hm_stats_query'):
            st.session_state.pop(key, None)
        st.session_state['hm_stats_identity'] = identity
    if _inventory_ui_gate(user, 'hm_stats_inline'):
        return
    today = _inventory_ui_day(now())
    a, b, c, d = st.columns([1.1, 1, 1.7, 1.1], vertical_alignment='bottom')
    choices = ['전체'] + list(deps)
    if st.session_state.get('hm_stats_department') not in choices:
        default = st.session_state.get('hm_dept', user.get('소속부서', '전체'))
        st.session_state['hm_stats_department'] = default if default in choices else '전체'
    dept = a.selectbox('부서', choices, key='hm_stats_department')
    period = b.selectbox('기간', ['이번 달', '기간 지정'], key='hm_stats_period')
    dates = c.date_input('조회 기간', value=(today.replace(day=1), today), max_value=today,
                         key='hm_stats_dates') if period == '기간 지정' else (today.replace(day=1), today)
    if period == '이번 달':
        c.caption(f'{dates[0]} ~ {dates[1]}')
    grouping = d.selectbox('집계', ['부서별', '품목별 합계'], key='hm_stats_grouping')
    if not isinstance(dates, (tuple, list)) or len(dates) != 2:
        st.info('조회할 시작일과 종료일을 선택하세요.')
        return
    start, end = map(str, dates)
    if start > end or end > str(today):
        st.error('조회 기간을 확인하세요. 종료일은 오늘까지 선택할 수 있습니다.')
        return
    a, b, c = st.columns([3.2, 1.8, .65], vertical_alignment='bottom')
    with a:
        view = hm_view('통계 보기', ['사용·재고', '사용내역 수정', '사용량 입력', '신청·취소'], key='hm_stats_view')
    query = b.text_input('품목검색', placeholder='품명 · 규격 · 코드', key='hm_stats_query')
    c.button('새로고침', key='hm_stats_reload', on_click=refresh)
    try:
        data = inventory_data(user)
    except (ValueError, PermissionError) as exc:
        st.error(str(exc))
        return
    codes = set(deps.values()) if dept == '전체' else {deps[dept]}
    items = search_items(data['items'], query, only_active=False, limit=1000000)
    ids = {row['병원품목ID'] for row in items}
    if view == '사용내역 수정':
        render_usage_history(user, None if dept == '전체' else deps[dept], date_from=start, date_to=end,
                             prefix='hm_stats_usage', data=data, department_codes=codes, item_ids=ids, show_reload=False)
        return
    if view == '사용량 입력':
        rows = _inventory_view_rows(data, items, None if dept == '전체' else deps[dept])
        key = _inventory_ui_key('hm_stats_add_inline', user, None if dept == '전체' else deps[dept])
        _inventory_entry_panel(user, data, rows, 'usage', key, date_default=min(today, _inventory_ui_day(end)),
                               context=[dept, query, start, end])
        return
    try:
        records = (inventory_statistics_records(data, start, end, codes, combine_items=grouping == '품목별 합계')
                   if view == '사용·재고' else request_statistics_records(data, start, end, codes, combine_items=grouping == '품목별 합계'))
    except (ValueError, PermissionError) as exc:
        st.error(str(exc))
        return
    records = [row for row in records if row['_item_id'] in ids]
    records.sort(key=lambda row: (row['부서'], row['품명'], row['규격'], row['_item_id']))
    columns = (['부서'] if dept == '전체' and grouping == '부서별' else []) + ['품명', '규격', '단위']
    if view == '사용·재고':
        columns += ['기간 시작 재고', '수령량', '사용량']
        if any(row['실사 확인 사용'] for row in records):
            columns.append('실사 확인 사용')
        columns += ['기타 조정', '기간 종료 재고']
        if end < str(today):
            columns.append('오늘 현재고')
        if any(row.get('_warnings') for row in records):
            columns.append('확인사항')
            for row in records:
                row['확인사항'] = ' / '.join(dict.fromkeys(row.get('_warnings') or []))
        st.caption('시작 재고 + 수령 − 사용 + 기타 조정 = 종료 재고 · 빈 재고는 미확인 · 사용량 수정은 「사용내역 수정」에서 합니다.')
    else:
        columns += ['신청량', '취소량', '수령량']
        st.caption('신청량은 취소 제외, 취소량은 조회 기간에 신청한 건 중 취소된 수량입니다. 수령량은 수령일 기준입니다.')
    if not records:
        st.info('조회 기간에 표시할 기록이 없습니다.')
        return
    frame = pd.DataFrame([{field: row.get(field) for field in columns} for row in records], columns=columns)
    config = {'품명': st.column_config.TextColumn('품명', width=390),
              '규격': st.column_config.TextColumn('규격', width=125),
              '단위': _inventory_text_column('단위', width=65),
              '부서': _inventory_text_column('부서', width=100),
              '확인사항': st.column_config.TextColumn('확인사항', width=260)}
    for field in columns:
        if field in ('부서', '품명', '규격', '단위', '확인사항'):
            continue
        frame[field] = pd.array(frame[field], dtype='Int64')
        config[field] = _inventory_number_column(field, format='%d', width=110,
            help='전체 사용량에 이미 포함된 실사 확인분입니다.' if field == '실사 확인 사용' else
                 '조회 종료일과 구분한 오늘 현재 재고입니다.' if field == '오늘 현재고' else None)
    st.dataframe(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(frame)),
                 row_height=32, column_config=config, key='hm_stats_readonly_table')
    filename = 'material_usage_inventory.csv' if view == '사용·재고' else 'material_request_statistics.csv'
    st.download_button('CSV 다운로드', frame.to_csv(index=False).encode('utf-8-sig'), filename, 'text/csv', key='hm_stats_download')




# Compact table workflows (shared helpers are defined before app startup).

def hm_grid_height(row_count, maximum=390):
    """Keep long lists inside the grid instead of growing the whole page."""
    return min(maximum, max(108, 38 + 32 * int(row_count)))


def hm_view(label, options, key, default=None):
    """A compact, required view switch; older deployments keep radio support."""
    import inspect
    options = list(options)
    initial = default if default in options else options[0]
    if st.session_state.get(key) not in options:
        st.session_state[key] = initial
    control = getattr(st, 'segmented_control', None)
    if control is not None:
        kwargs = {'key': key, 'selection_mode': 'single', 'label_visibility': 'collapsed'}
        if 'required' in inspect.signature(control).parameters:
            kwargs['required'] = True
        value = control(label, options, **kwargs)
        return value if value in options else initial
    return st.radio(label, options, horizontal=True, key=key, label_visibility='collapsed')


def hm_cell_text(value):
    if value is None or (not isinstance(value, (list, tuple, dict)) and pd.isna(value)):
        return ''
    return safe_str(value)


def hm_pick_table(frame, key, column_config=None):
    """Click a data cell, without enabling the dataframe's row-checkbox rail."""
    # Inspect the public version instead of attempting a partially registered
    # widget twice. Cell selection is available since Streamlit 1.49.
    match = re.match(r'(\d+)\.(\d+)', safe_str(getattr(st, '__version__', '')))
    supports_cells = bool(match and tuple(map(int, match.groups())) >= (1, 49))
    if supports_cells:
        event = st.dataframe(frame, hide_index=True, use_container_width=True,
                             height=hm_grid_height(len(frame)), row_height=32,
                             column_config=column_config or {}, key=key,
                             on_select='rerun', selection_mode='single-cell')
        selected = event.selection.get('cells', [])
        if selected and 0 <= int(selected[0][0]) < len(frame):
            return int(selected[0][0])
        return None
    # No checkbox fallback on older Streamlit. The row selector is only used for
    # read-only reference picking; normal work uses editable cells on all versions.
    st.dataframe(frame, hide_index=True, use_container_width=True,
                 height=hm_grid_height(len(frame)), row_height=32,
                 column_config=column_config or {})
    return st.selectbox('상세를 볼 항목', list(range(len(frame))), index=None,
                        format_func=lambda i: ' · '.join(str(v) for v in frame.iloc[i].tolist()[:3]),
                        key=key+'_pick', placeholder='항목 선택') if len(frame) else None


def hm_catalog_batch_save(changes):
    """Validate every changed row before one sparse RAW catalog write."""
    must_master()
    require_real_session_write()
    if st.session_state.get('forced_change'):
        raise PermissionError('PIN 변경 후 저장하세요.')
    changes = list(changes)
    if not changes:
        return 0
    ids = [safe_str(row.get('snapshot', {}).get('병원품목ID')) for row in changes]
    if any(not value for value in ids) or len(set(ids)) != len(ids):
        raise ValueError('품목 식별정보가 없거나 중복되었습니다. 표를 다시 불러오세요.')
    with request_write_lock(), catalog_write_lock():
        must_master()
        headers, rows = sheet_data('Hospital_Master')
        by_id = _inventory_unique(rows, '병원품목ID', '품목')
        staged, edits = dict(by_id), []
        department_rows = None
        pack_fields = {'관리단위', '재고기준단위', '관리단위당수량'}
        for entry, item_id in zip(changes, ids):
            selected, supplied = entry['snapshot'], entry['values']
            changed = master_item_pending_changes(selected, supplied)
            if not changed:
                continue
            require_columns(headers, list(changed), 'Hospital_Master')
            current = by_id.get(item_id)
            if current is None:
                raise ValueError(f'{item_id}: 등록정보가 없어졌습니다. 새로고침해 주세요.')
            checked = set(changed)
            if checked & pack_fields:
                checked |= pack_fields & set(headers)
            if any(safe_str(current.get(f)) != safe_str(selected.get(f)) for f in checked):
                raise ValueError(f'{item_id}: 다른 곳에서 수정된 항목이 있습니다. 새로고침 후 다시 입력하세요.')
            candidate = {**current, **changed}
            if not safe_str(candidate.get('관리품명')):
                raise ValueError(f'{item_id}: 품명을 입력하세요.')
            if '부서명' in changed:
                if department_rows is None:
                    _, department_rows = sheet_data('Dept')
                allowed = {'전부서', '전체', '*'} | {safe_str(r.get(f)) for r in department_rows for f in ('부서명', '그룹명')} | department_tags(current.get('부서명'))
                if department_tags(changed['부서명']) - allowed:
                    raise ValueError(f'{item_id}: 등록되지 않은 사용부서입니다. 부서명 또는 그룹명을 쉼표로 구분하세요.')
            if set(changed) & pack_fields:
                pack_details(candidate, strict=True)
            staged[item_id] = candidate
            edits.append((current, changed))
        if not edits:
            return 0
        for current, changed in edits:
            code = safe_str(changed.get('OCS_수가코드')).upper()
            if code and sum(safe_str(r.get('OCS_수가코드')).upper() == code for r in staged.values()) > 1:
                raise ValueError('동일 OCS 수가코드가 다른 품목에 등록되어 있습니다: ' + code)
        changed_pack = {r['병원품목ID'] for r, fields in edits if set(fields) & pack_fields}
        if changed_pack:
            history = sheet_data('Hospital_Stock')[1] + sheet_data('Hospital_Request')[1] + movement_rows(fresh=True)[1]
            used = {safe_str(r.get('병원품목ID')) for r in history}
            if changed_pack & used:
                raise ValueError('재고·신청·이동 이력이 있는 품목은 단위와 포장수량을 바로 바꿀 수 없습니다: ' + ', '.join(sorted(changed_pack & used)))
        stamp = now()
        operations = []
        for current, fields in edits:
            if '수정자' in headers:
                fields['수정자'] = safe_str(st.session_state.get('employee_id'))
            if '수정일' in headers:
                fields['수정일'] = stamp
            for field, value in fields.items():
                operations.append({'range': f'{colref(headers.index(field)+1)}{current["_row"]}', 'values': [[safe_str(value)]]})
        must_master()
        ws('Hospital_Master').batch_update(operations, value_input_option='RAW')
    refresh()
    return len(edits)


def hm_catalog_columns(headers, group, user):
    master = can_view_purchase_price(user)
    groups = {
        '기본정보': ['관리품명','관리규격','관리단위','관리단위당수량','부서명','구입처명1','업체_단가','Hira_상한금액','Hira_적용일자','대분류','중분류','사용여부','비고','병원품목ID'],
        '업체·구입처': ['관리품명','관리규격','업체_제품명','업체_규격','구입처명1','구입처명2','업체_단가','비고','병원품목ID'],
        '코드·단위': ['관리품명','관리규격','병원품목ID','OCS_수가코드','OCS_표준코드','OCS_한글명','OCS_영문명','Hira_코드','관리단위','관리단위당수량','재고기준단위'],
        '심평원': ['관리품명','관리규격','Hira_코드','Hira_상한금액','Hira_적용일자'] + [f for f in headers if f.startswith('Hira_')],
        '전체 등록정보': ['관리품명','관리규격'] + list(headers),
    }
    if not master and group == '기본정보':
        groups['기본정보'] = ['관리품명','관리규격','관리단위','관리단위당수량','부서명','구입처명1','Hira_상한금액','Hira_적용일자','대분류','중분류','비고','병원품목ID']
    blocked = {'업체_단가', '구입단가', '매입단가', '매입금액', '구입금액', '구매단가', '구매금액', '원가'}
    user_fields = (set(MASTER_ITEM_EDITABLE_FIELDS) - blocked) | {'병원품목ID','등록자','등록일','수정자','수정일'} | {f for f in headers if f.startswith('Hira_')}
    return list(dict.fromkeys(f for f in groups.get(group, groups['기본정보'])
                              if f in headers and f != '_row' and (master or f in user_fields and f not in blocked)))


def render_catalog_grid(user, items, *, prefix='hm_catalog_cells', headers=None):
    """One table; a view switch changes columns, never opens a second editor."""
    headers = headers if headers is not None else catalog()[0]
    master = can_view_purchase_price(user)
    group = hm_view('품목정보 보기', ['기본정보','업체·구입처','코드·단위','심평원','전체 등록정보'], prefix+'_view')
    fields = hm_catalog_columns(headers, group, user)
    if not items:
        st.info('검색된 품목이 없습니다.')
        return
    identity = (user.get('사번'), master, st.session_state.get('hm_acting_dept'), group,
                [r.get('병원품목ID') for r in items], st.session_state.get('hm_grid_epoch', 0))
    token = hashlib.sha256(repr(identity).encode()).hexdigest()[:18]
    state_key = prefix+'_snapshot'
    state = st.session_state.get(state_key)
    if not isinstance(state, dict) or state.get('token') != token:
        state = {'token':token, 'rows':[dict(row) for row in items]}
        st.session_state[state_key] = state
    selected = state['rows']
    frame = pd.DataFrame([{f: safe_str(r.get(f)) for f in fields} for r in selected], columns=fields)
    editable = [f for f in fields if f in MASTER_ITEM_EDITABLE_FIELDS] if master and group != '심평원' else []
    config = {}
    labels = {'관리품명':'품명','관리규격':'규격','관리단위':'단위','관리단위당수량':'포장','병원품목ID':'품목ID','부서명':'사용부서'}
    for field in fields:
        label = labels.get(field, master_item_field_label(field))
        width = 390 if field == '관리품명' else 260 if field == '비고' else 190 if field in ('업체_제품명','OCS_한글명','OCS_영문명') else 110
        if field in ('관리단위','관리단위당수량','사용여부'):
            width = 65
        hint = '쉼표로 구분하여 여러 부서를 입력할 수 있습니다.' if field == '부서명' else None
        config[field] = _inventory_text_column(label, width=width, help=hint) if field in ('관리단위','관리단위당수량','업체_단가','Hira_상한금액') else st.column_config.TextColumn(label, width=width, help=hint)
    if '사용여부' in editable:
        config['사용여부'] = st.column_config.SelectboxColumn('사용', options=['Y','N'], width=65)
    if 'Hira_상한금액' in frame:
        frame['Hira_상한금액'] = frame['Hira_상한금액'].map(catalog_amount)
    for field in ('Hira_적용일자','Hira_종료일자','Hira_최초등재일'):
        if field in frame:
            frame[field] = frame[field].map(hira_normalized_date)
    st.caption(f'{len(selected):,}품목 · '+('셀 수정 후 변경 저장' if editable else '조회 전용')+' · 가로 스크롤로 추가 항목 확인')
    if not editable:
        st.dataframe(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(frame)),
                     row_height=32, column_config=config)
        if group == '심평원' and st.button('최신 공식정보 검색', key=prefix+'_official'):
            st.session_state['nav'] = '심평원 조회'
            st.rerun()
        return
    with st.form(prefix+'_form_'+token, border=False):
        edited = st.data_editor(frame, hide_index=True, use_container_width=True, height=hm_grid_height(len(frame)),
                                row_height=32, num_rows='fixed', column_config=config,
                                disabled=[f for f in fields if f not in editable], key=prefix+'_grid_'+token)
        left, right, _ = st.columns([1.15, 1, 6])
        save = left.form_submit_button('변경 저장', type='primary', use_container_width=True)
        reload = right.form_submit_button('새로고침', use_container_width=True)
    if reload:
        refresh()
        st.rerun()
    if save:
        try:
            changes = []
            for original, row in zip(selected, edited.to_dict('records')):
                values = {f: hm_cell_text(row.get(f)) for f in editable
                          if hm_cell_text(row.get(f)) != safe_str(original.get(f))}
                if values:
                    changes.append({'snapshot': original, 'values': values})
            count = hm_catalog_batch_save(changes)
            if count:
                st.session_state['hm_notice'] = f'{count:,}품목 수정 완료'
                st.rerun()
            else:
                st.info('변경된 내용이 없습니다.')
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
        except Exception:
            LOGGER.exception('Catalog table write response uncertain')
            st.warning('저장 응답을 확인하지 못했습니다. 새로고침하여 저장값을 먼저 확인해 주세요.')


def hm_registration_result(batch_id, fields):
    """Read-only lookup for a possibly committed single-item registration."""
    _bulk_require_master()
    headers, rows = sheet_data('Hospital_Master')
    matches = [r for r in rows if r.get('일괄등록ID') == batch_id and r.get('일괄등록행ID') == 'single']
    if not matches:
        return None
    if len(matches) != 1:
        raise ValueError('등록 표식이 중복되었습니다. 품목목록을 확인해 주세요.')
    row = matches[0]
    if any(safe_str(row.get(f)) != safe_str(v) for f, v in fields.items() if f in headers):
        raise ValueError('등록된 값이 현재 입력과 다릅니다. 품목관리에서 확인해 주세요.')
    return row['병원품목ID']


def hm_single_registration_fields(fields, *, force=False, reason='', department_rows=None):
    """Use one canonical payload for validation, persistence and reconciliation."""
    fields = {k: safe_str(v) for k, v in dict(fields).items()}
    allowed = set(MASTER_ITEM_EDITABLE_FIELDS) | {'Hira_코드'}
    if set(fields) - allowed:
        raise ValueError('등록할 수 없는 항목이 포함되어 있습니다.')
    clean = master_item_pending_changes({}, {k:v for k,v in fields.items() if k in MASTER_ITEM_EDITABLE_FIELDS})
    fields.update(clean)
    fields.setdefault('사용여부', 'Y')
    if not fields.get('관리품명'):
        raise ValueError('품명을 입력하세요.')
    if fields.get('관리단위'):
        unit, base, factor = pack_details(fields, strict=True)
        fields.update({'관리단위':unit,'재고기준단위':base,'관리단위당수량':str(factor)})
    elif str(fields.get('관리단위당수량') or '1') != '1' or fields.get('재고기준단위'):
        raise ValueError('관리단위 없이 포장환산을 지정할 수 없습니다.')
    if fields.get('부서명'):
        if department_rows is None:
            _, department_rows = sheet_data('Dept')
        dept_value, errors, _ = _bulk_normalise_departments(fields['부서명'], department_rows)
        if errors:
            raise ValueError(' / '.join(errors))
        fields['부서명'] = dept_value
    if force:
        if not safe_str(reason):
            raise ValueError('중복 허용 등록은 사유를 입력하세요.')
        fields['비고'] = (fields.get('비고','')+' | ' if fields.get('비고') else '')+'[강제등록] '+safe_str(reason)
    return fields


def hm_save_single_registration(fields, chosen, *, force=False, reason='', batch_id=''):
    """Same registration rules, with a stable marker for a single-click table save."""
    _bulk_require_master()
    if not re.fullmatch(r'[a-f0-9]{32}', batch_id):
        raise ValueError('등록 작업 식별자가 올바르지 않습니다.')
    official_fields, live = {}, {}
    if chosen:
        live = verified_index_selection(chosen, official_lookup(chosen['mcatCd']))
        official_fields = hira_official_fields(live)
        if not all(official_fields.get(k) for k in ('Hira_코드','Hira_품명','Hira_적용일자')):
            raise ValueError('공식정보 필수 항목을 확인할 수 없습니다.')
        previous = hira_official_fields(chosen)
        if any(official_fields.get(k) != previous.get(k) for k in ('Hira_상한금액','Hira_적용일자','Hira_종료일자','Hira_구분','Hira_단위')):
            raise ValueError('공식정보가 변경되었습니다. 심평원 품목을 다시 조회하세요.')
    with catalog_write_lock():
        _bulk_require_master()
        fields = hm_single_registration_fields(fields, force=force, reason=reason)
        if not chosen:
            fields['Hira_코드'] = ''
        headers, rows = registration_rows('Hospital_Master')
        require_columns(headers, BULK_ITEM_REQUIRED_HEADERS, 'Hospital_Master')
        _inventory_unique(rows, '병원품목ID', '품목')
        expected = {**fields, **official_fields, 'OCS_한글명': fields['관리품명']}
        already = hm_registration_result(batch_id, expected)
        if already:
            refresh()
            return already
        candidates = registration_candidates(rows, live, fields)
        if any(x[3] for x in candidates):
            raise ValueError('동일 OCS 수가코드가 이미 등록되어 있습니다.')
        # Unlike a missing spec in a fuzzy search, a blank matching spec is also
        # a duplicate for registration; don't create invisible exact duplicates.
        exact = any(normalize(r.get('관리품명')) == normalize(fields['관리품명']) and
                    normalize(r.get('관리규격')) == normalize(fields.get('관리규격')) for r in rows)
        if exact and not force:
            raise ValueError('동일 품명·규격이 있습니다. 별도 품목이면 등록방식을 중복 허용으로 바꾸고 사유를 입력하세요.')
        new_headers = list(headers)
        new_headers.extend(k for k in BULK_ITEM_OPTIONAL_HEADERS if k not in new_headers)
        stamp, actor, iid = now(), safe_str(st.session_state.get('employee_id')), next_id(rows)
        expected.update({'병원품목ID':iid,'등록자':actor,'수정자':actor,'등록일':stamp,'수정일':stamp,
                         '일괄등록ID':batch_id,'일괄등록행ID':'single'})
        start = max((int(r['_row']) for r in rows), default=1)+1
        operations = []
        if len(headers) != len(new_headers):
            operations.append({'range':f'{colref(len(headers)+1)}1:{colref(len(new_headers))}1', 'values':[new_headers[len(headers):]]})
        operations.append({'range':f'A{start}:{colref(len(new_headers))}{start}', 'values':[[safe_str(expected.get(h)) for h in new_headers]]})
        sheet = ws('Hospital_Master')
        if len(new_headers) > sheet.col_count:
            sheet.add_cols(len(new_headers)-sheet.col_count)
        if start > sheet.row_count:
            sheet.add_rows(start-sheet.row_count)
        _bulk_require_master()
        sheet.batch_update(operations, value_input_option='RAW')
        refresh()
        return iid


REQUEST_TABLE_AUDIT_HEADERS = ['처리작업ID', '처리작업서명', '처리작업건수']


REQUEST_TABLE_REJECT_HEADERS = ['반려자사번', '반려일시', '반려사유']


REQUEST_TABLE_STAGE_LABELS = {'new': '신청', 'approve': '승인', 'receive': '수령', 'cancel': '취소', 'reject': '반려'}


REQUEST_TABLE_STAGE_HEADERS = [label + suffix for label in REQUEST_TABLE_STAGE_LABELS.values()
                               for suffix in ('작업ID', '작업서명', '작업건수')]


REQUEST_TABLE_SNAPSHOT_FIELDS = tuple(dict.fromkeys(
    REQUEST_REQUIRED + ['환산수량', '재고기준단위', '수령자', '수령일']
    + REQUEST_CANCEL_HEADERS + REQUEST_TABLE_REJECT_HEADERS + REQUEST_TABLE_AUDIT_HEADERS
    + REQUEST_TABLE_STAGE_HEADERS))


def _request_table_digest(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                    separators=(',', ':'), default=str).encode()).hexdigest()


def _request_table_row_signature(row):
    return _request_table_digest({field: safe_str(row.get(field)) for field in REQUEST_TABLE_SNAPSHOT_FIELDS})


def _request_table_item_signature(item):
    return _request_table_digest({field: safe_str(item.get(field)) for field in
        ('병원품목ID', '관리품명', '관리규격', '관리단위', '관리단위당수량', '재고기준단위', '사용여부')})


def _request_table_quantity(value, *, blank=False, zero=False):
    from decimal import Decimal, InvalidOperation
    if value is None or pd.isna(value) or safe_str(value) == '':
        if blank:
            return None
        raise ValueError('수량을 입력해 주세요.')
    if isinstance(value, bool):
        raise ValueError('수량은 정수로 입력해 주세요.')
    try:
        number = Decimal(safe_str(value).replace(',', ''))
    except (InvalidOperation, ValueError):
        raise ValueError('수량은 정수로 입력해 주세요.') from None
    if not number.is_finite() or number != number.to_integral_value():
        raise ValueError('수량은 정수로 입력해 주세요.')
    quantity = int(number)
    if not (0 if zero else 1) <= quantity <= 100000000:
        raise ValueError('수량은 ' + ('0' if zero else '1') + '~100,000,000 범위로 입력해 주세요.')
    return quantity


def _request_table_principal(user):
    require_real_session_write()
    if st.session_state.get('forced_change'):
        raise PermissionError('PIN 변경을 마친 후 저장해 주세요.')
    _, staff = sheet_data('Emp')
    staff_by_id = _inventory_unique(staff, '사번', '직원')
    login = staff_by_id.get(safe_str(st.session_state.get('employee_id')))
    if not login or not active(login.get('사용여부')) or safe_str(login.get('변경필요')).upper() == 'Y':
        raise PermissionError('로그인 또는 PIN 변경 상태를 확인해 주세요.')
    principal = workflow_principal(user)
    if safe_str(principal.get('권한')).upper() not in ('MASTER', 'USER'):
        raise PermissionError('신청·처리 권한이 없습니다.')
    if safe_str(principal.get('권한')).upper() == 'MASTER':
        must_master()
    return principal


def _request_table_build(principal, actions, headers, rows, prepared_at):
    """Resolve every proposed row against fresh data before any value write."""
    if not isinstance(actions, (list, tuple)) or not actions or len(actions) > 500:
        raise ValueError('처리할 내용을 입력해 주세요. 한 번에 500건까지 저장할 수 있습니다.')
    require_columns(headers, REQUEST_REQUIRED, 'Hospital_Request')
    request_by_id = _inventory_unique(rows, '신청ID', '신청')
    catalog_headers, items = sheet_data('Hospital_Master')
    require_columns(catalog_headers, MASTER_REQUIRED, 'Hospital_Master')
    item_by_id = _inventory_unique(items, '병원품목ID', '품목')
    permitted = request_cancel_departments(principal, fresh=True)
    master = safe_str(principal.get('권한')).upper() == 'MASTER'
    actor = safe_str(st.session_state.get('employee_id'))
    normalized, templates, targets = [], [], set()
    receipt_history = None
    for supplied in actions:
        if not isinstance(supplied, dict):
            raise ValueError('처리할 표의 행 정보를 다시 확인해 주세요.')
        kind = safe_str(supplied.get('kind'))
        if kind not in ('new', 'approve', 'receive', 'cancel', 'reject'):
            raise ValueError('선택한 처리 방법을 확인해 주세요.')
        if kind == 'new':
            require_columns(headers, ['환산수량', '재고기준단위'], 'Hospital_Request')
            code, item_id = safe_str(supplied.get('department_code')), safe_str(supplied.get('item_id'))
            if code not in permitted.values():
                raise PermissionError('현재 신청할 수 있는 부서가 아닙니다.')
            item = item_by_id.get(item_id)
            if not item or not active(item.get('사용여부')):
                raise ValueError('사용중지되었거나 없는 품목입니다. 새로고침해 주세요.')
            pack = list(pack_details(item, strict=True))
            expected_pack = supplied.get('expected_pack', pack)
            expected_item = supplied.get('expected_item', _request_table_item_signature(item))
            if list(expected_pack) != pack or expected_item != _request_table_item_signature(item):
                raise ValueError('표시한 품목의 정보·단위·포장수량이 변경되었습니다. 새로고침해 주세요.')
            quantity = _request_table_quantity(supplied.get('quantity'))
            if quantity * pack[2] > 100000000:
                raise ValueError('신청수량을 낱개로 환산하면 100,000,000을 초과합니다.')
            memo = safe_str(supplied.get('memo'))
            if len(memo) > 500:
                raise ValueError('신청 비고는 500자 이내로 입력해 주세요.')
            target = ('new', code, item_id)
            action = {'kind': kind, 'department_code': code, 'item_id': item_id,
                      'quantity': quantity, 'memo': memo, 'expected_pack': pack,
                      'expected_item': expected_item}
            values = {'신청일': prepared_at, '부서코드': code, '신청자사번': principal['사번'],
                      '병원품목ID': item_id, '신청수량': quantity, '신청단위': pack[0],
                      '환산수량': pack[2], '재고기준단위': pack[1], '처리상태': '신청',
                      '비고': delegated_memo(principal, memo, '신청')}
            template = {'new': True, 'request_id': '', 'values': values}
        else:
            request_id = safe_str(supplied.get('request_id'))
            record = request_by_id.get(request_id)
            if not record:
                raise ValueError('신청 내역이 없어졌습니다. 새로고침해 주세요.')
            snapshot = supplied.get('expected_snapshot')
            if not snapshot or snapshot != _request_table_row_signature(record):
                raise ValueError('다른 곳에서 신청 상태·수량·내용이 변경되었습니다. 새로고침 후 다시 입력해 주세요.')
            code, item_id = record.get('부서코드'), record.get('병원품목ID')
            if not master and code not in permitted.values():
                raise PermissionError('담당부서의 신청만 처리할 수 있습니다.')
            if kind in ('approve', 'reject') and not master:
                raise PermissionError('승인·반려는 MASTER만 처리할 수 있습니다.')
            if kind in ('approve', 'cancel', 'reject') and record.get('처리상태') != '신청':
                raise ValueError('승인 전 신청대기 건만 승인·취소·반려할 수 있습니다.')
            if kind == 'receive' and record.get('처리상태') not in ('승인', '출고'):
                raise ValueError('승인 또는 출고된 건만 수령할 수 있습니다.')
            if kind == 'cancel' and not request_cancel_allowed(record, principal, departments_map=permitted):
                raise PermissionError('본인의 신청대기 건만 취소할 수 있습니다. 다른 신청은 MASTER에게 요청해 주세요.')
            reason = safe_str(supplied.get('reason'))
            if len(reason) > 300 or kind in ('cancel', 'reject') and not reason:
                raise ValueError('취소·반려 사유는 필수이며 1~300자로 입력해 주세요.')
            quantity = None
            if kind in ('approve', 'receive'):
                require_columns(headers, ['환산수량', '재고기준단위'], 'Hospital_Request')
                item = item_by_id.get(item_id)
                if not item:
                    raise ValueError('품목 마스터에서 신청 품목을 찾을 수 없습니다.')
                if kind == 'approve' and not active(item.get('사용여부')):
                    raise ValueError('사용중지 품목의 신청은 승인할 수 없습니다.')
                unit, base, factor = pack_details(item, strict=True)
                recorded_factor = posint(record.get('환산수량') or '1')
                recorded_base = safe_str(record.get('재고기준단위')).upper() or base
                if (safe_str(record.get('신청단위')).upper(), recorded_base, recorded_factor) != (unit, base, factor):
                    raise ValueError('신청 당시 단위·포장수량과 현재 품목 기준이 다릅니다. MASTER가 확인해 주세요.')
                quantity = (_request_table_quantity(supplied.get('quantity')) if kind == 'approve'
                            else posint(record.get('출고수량') or record.get('신청수량')))
                if quantity * factor > 100000000:
                    raise ValueError('출고 환산수량이 100,000,000을 초과합니다.')
                if kind == 'receive':
                    if receipt_history is None:
                        stock_headers, stocks = sheet_data('Hospital_Stock')
                        require_columns(stock_headers, STOCK_REQUIRED, 'Hospital_Stock')
                        _, movements = movement_rows(fresh=True)
                        receipt_history = stocks + movements
                        stock_keys = [(r.get('부서코드'), r.get('병원품목ID')) for r in stocks]
                        if len(stock_keys) != len(set(stock_keys)):
                            raise ValueError('같은 부서·품목의 재고 행이 중복되었습니다. MASTER 확인이 필요합니다.')
                    if any((r.get('부서코드'), r.get('병원품목ID')) == (code, item_id)
                           and safe_str(r.get('재고단위')).upper() != base for r in receipt_history):
                        raise ValueError('기존 재고·사용 이력의 단위와 현재 품목 기준이 다릅니다.')
                    if any((r.get('부서코드'), r.get('병원품목ID')) == (code, item_id)
                           and r.get('처리상태') == '수령완료'
                           and safe_str(r.get('재고기준단위')).upper() not in ('', base) for r in rows):
                        raise ValueError('과거 수령 내역의 재고단위와 현재 품목 기준이 다릅니다.')
            if kind == 'approve':
                values = {'처리상태': '승인', '승인자': actor, '승인일': prepared_at,
                          '출고수량': quantity, '출고일': prepared_at}
            elif kind == 'receive':
                values = {'처리상태': '수령완료', '수령자': principal['사번'], '수령일': prepared_at}
            elif kind == 'cancel':
                values = {'처리상태': REQUEST_CANCEL_STATUS, '취소자사번': actor, '취소일시': prepared_at,
                          '취소사유': reason, '대리취소대상사번': principal['사번'] if actor != principal['사번'] else ''}
            else:
                values = {'처리상태': '반려', '반려자사번': actor, '반려일시': prepared_at, '반려사유': reason}
            if kind in ('approve', 'receive') and (reason or actor != principal['사번']):
                note = safe_str(record.get('비고'))
                if reason:
                    note += (' | ' if note else '') + ('승인 메모: ' if kind == 'approve' else '수령 메모: ') + reason
                values['비고'] = delegated_memo(principal, note, '승인' if kind == 'approve' else '수령')
            target = ('existing', request_id)
            action = {'kind': kind, 'request_id': request_id, 'expected_snapshot': snapshot,
                      'department_code': code, 'item_id': item_id, 'quantity': quantity, 'reason': reason}
            template = {'new': False, 'request_id': request_id, 'values': values}
        if target in targets:
            raise ValueError('같은 신청 또는 품목을 한 번에 두 번 처리할 수 없습니다.')
        targets.add(target)
        normalized.append(action)
        templates.append(template)
    payload = {'actions': normalized, 'owner_id': principal['사번'], 'operator_id': actor}
    return {**payload, 'prepared_at': prepared_at, 'rows': templates,
            'payload_hash': _request_table_digest(payload),
            'signature': _request_table_digest({'payload': payload, 'rows': templates, 'prepared_at': prepared_at})}


def request_table_prepare(user, actions):
    with request_write_lock(), catalog_write_lock():
        principal = _request_table_principal(user)
        headers, rows = sheet_data('Hospital_Request')
        return _request_table_build(principal, actions, headers, rows, now())


def _request_table_identity(user, plan, token):
    principal = _request_table_principal(user)
    if not isinstance(plan, dict) or not re.fullmatch(r'[0-9a-f]{32}', safe_str(token)):
        raise ValueError('저장 작업 정보를 다시 생성해 주세요.')
    if plan.get('owner_id') != principal['사번'] or plan.get('operator_id') != st.session_state.get('employee_id'):
        raise PermissionError('신청·처리할 직원 또는 로그인 계정이 변경되었습니다.')
    actions, rows = plan.get('actions'), plan.get('rows')
    if (not isinstance(actions, list) or not actions or len(actions) > 500
            or not isinstance(rows, list) or len(rows) != len(actions)):
        raise ValueError('저장할 행 정보를 다시 확인해 주세요.')
    payload = {'actions': actions, 'owner_id': plan['owner_id'], 'operator_id': plan['operator_id']}
    if (plan.get('payload_hash') != _request_table_digest(payload)
            or plan.get('signature') != _request_table_digest({'payload': payload, 'rows': rows,
                                                              'prepared_at': plan.get('prepared_at')})):
        raise ValueError('저장할 내용이 변경되었습니다. 다시 입력해 주세요.')
    if plan.get('_commit_token') not in (None, token):
        raise ValueError('동일 작업의 저장 식별번호가 변경되었습니다.')
    return principal


def _request_table_target_rows(plan, token):
    targets = []
    for index, template in enumerate(plan['rows']):
        request_id = (uuid.uuid5(uuid.NAMESPACE_URL, 'hismedi-request:' + token + ':' + str(index + 1)).hex
                      if template['new'] else template['request_id'])
        values = dict(template['values'])
        values.update({'처리작업ID': token, '처리작업서명': plan['payload_hash'], '처리작업건수': len(plan['rows'])})
        kind = plan['actions'][index]['kind']
        stage = REQUEST_TABLE_STAGE_LABELS[kind]
        # These cells belong to one lifecycle step. A later receipt writes its
        # own step marker, preserving proof that the earlier approval succeeded.
        values.update({stage + '작업ID': token, stage + '작업서명': plan['payload_hash'],
                       stage + '작업건수': len(plan['rows'])})
        if template['new']:
            values['신청ID'] = request_id
        targets.append({'new': template['new'], 'kind': kind, 'request_id': request_id, 'values': values})
    return targets


def _request_table_saved_result(plan, token, rows):
    lookup = _inventory_unique(rows, '신청ID', '신청')
    targets = _request_table_target_rows(plan, token)
    expected_ids = {r['request_id'] for r in targets}
    marker_fields = ['처리작업ID'] + [label + '작업ID' for label in REQUEST_TABLE_STAGE_LABELS.values()]
    saved = [r for r in rows if any(safe_str(r.get(field)) == token for field in marker_fields)]
    if any(r['신청ID'] not in expected_ids for r in saved):
        raise ValueError('같은 작업번호가 다른 신청에서 발견되었습니다. MASTER가 확인해 주세요.')
    verified = []
    immutable_request = ['신청ID', '신청일', '부서코드', '신청자사번', '병원품목ID',
                         '신청수량', '신청단위', '환산수량', '재고기준단위']
    for target, action in zip(targets, plan['actions']):
        current = lookup.get(target['request_id'])
        if current is None:
            continue
        values = target['values']
        stage = REQUEST_TABLE_STAGE_LABELS[target['kind']]
        stage_fields = [stage + suffix for suffix in ('작업ID', '작업서명', '작업건수')]
        common_matches = safe_str(current.get('처리작업ID')) == token
        stage_matches = safe_str(current.get(stage + '작업ID')) == token
        if target['new']:
            # Creation also has a deterministic, immutable request ID. Later
            # approval/cancellation may legitimately alter its status and memo.
            checked = values if common_matches else {field: values.get(field) for field in immutable_request}
            if stage_matches:
                checked = {**checked, **{field: values[field] for field in stage_fields}}
        elif target['kind'] == 'approve' and current.get('처리상태') in ('출고', '수령완료'):
            if not stage_matches:
                continue
            checked = {field: values[field] for field in stage_fields + ['승인자', '승인일', '출고수량', '출고일']}
            checked.update({'부서코드': action['department_code'], '병원품목ID': action['item_id']})
        elif common_matches or stage_matches:
            checked = values if common_matches else {field: value for field, value in values.items()
                                                     if field not in REQUEST_TABLE_AUDIT_HEADERS}
        else:
            continue
        if any(safe_str(current.get(field)) != safe_str(value) for field, value in checked.items()):
            raise ValueError('저장된 처리 결과의 식별정보·수량이 일치하지 않습니다. 다시 저장하지 말고 MASTER가 확인해 주세요.')
        verified.append(target['request_id'])
    if len(verified) == len(targets):
        return {'count': len(targets), 'request_ids': sorted(expected_ids), 'replayed': True}
    if verified or saved:
        raise ValueError('일부 처리 결과만 확인되었습니다. 중복 저장하지 말고 MASTER가 확인해 주세요.')
    return None


def request_table_commit(user, plan, token):
    """One RAW batch; stable IDs and fixed retry positions avoid duplicate appends."""
    with request_write_lock(), catalog_write_lock():
        principal = _request_table_identity(user, plan, token)
        headers, rows = sheet_data('Hospital_Request')
        saved = _request_table_saved_result(plan, token, rows)
        if saved is not None:
            return saved
        checked = _request_table_build(principal, plan['actions'], headers, rows, plan['prepared_at'])
        if checked['signature'] != plan['signature']:
            raise ValueError('신청·처리 내용이 변경되었습니다. 새로고침해 주세요.')
        targets = _request_table_target_rows(plan, token)
        lookup = _inventory_unique(rows, '신청ID', '신청')
        updated_headers = list(headers)
        operations = []
        for target in targets:
            for field in target['values']:
                if field not in updated_headers:
                    updated_headers.append(field)
                    operations.append({'range': f'{colref(len(updated_headers))}1', 'values': [[field]]})
        plan['_commit_token'] = token
        positions = plan.setdefault('_new_positions', {})
        occupied = {int(r['_row']): r.get('신청ID') for r in rows}
        next_row = max([1] + list(occupied) + list(positions.values())) + 1
        required_row = 1
        for target in targets:
            request_id, values = target['request_id'], target['values']
            if target['new']:
                if request_id not in positions:
                    positions[request_id] = next_row
                    next_row += 1
                number = positions[request_id]
                if number in occupied:
                    raise ValueError('저장 위치의 내용이 변경되었습니다. 중복 신청하지 말고 MASTER가 확인해 주세요.')
                operations.append({'range': f'A{number}:{colref(len(updated_headers))}{number}',
                                   'values': [[safe_str(values.get(field)) for field in updated_headers]]})
            else:
                number = int(lookup[request_id]['_row'])
                for field, value in values.items():
                    operations.append({'range': f'{colref(updated_headers.index(field) + 1)}{number}', 'values': [[safe_str(value)]]})
            required_row = max(required_row, number)
        # Refresh permission immediately before writing, including delegated dept.
        final_principal = _request_table_identity(user, plan, token)
        allowed = set(request_cancel_departments(final_principal, fresh=True).values())
        master = safe_str(final_principal.get('권한')).upper() == 'MASTER'
        if any((action['kind'] == 'new' or not master) and action['department_code'] not in allowed for action in plan['actions']):
            raise PermissionError('저장 중 부서 권한이 변경되었습니다.')
        sheet = ws('Hospital_Request')
        plan['_write_started'] = True
        if len(updated_headers) > sheet.col_count:
            sheet.add_cols(len(updated_headers) - sheet.col_count)
        if required_row > sheet.row_count:
            sheet.add_rows(required_row - sheet.row_count)
        sheet.batch_update(operations, value_input_option='RAW')
        plan['_write_started'] = False
    refresh()
    return {'count': len(targets), 'request_ids': [r['request_id'] for r in targets], 'replayed': False}


def request_table_reconcile(user, plan, token):
    """Read-only recovery. A changed original cannot be treated as an empty save."""
    with request_write_lock(), catalog_write_lock():
        _request_table_identity(user, plan, token)
        _, rows = sheet_data('Hospital_Request')
        saved = _request_table_saved_result(plan, token, rows)
        if saved is not None:
            return saved
        lookup = _inventory_unique(rows, '신청ID', '신청')
        for action in plan['actions']:
            if action['kind'] != 'new':
                current = lookup.get(action['request_id'])
                if not current or _request_table_row_signature(current) != action['expected_snapshot']:
                    raise ValueError('신청 내용이 다른 작업으로 변경되었습니다. 추가 저장 전에 MASTER가 확인해 주세요.')
        return None


def _request_table_pending_key():
    return 'hm_request_table_pending_' + safe_str(st.session_state.get('employee_id'))


def _request_table_ui_key(prefix, user, scope):
    identity = (st.session_state.get('employee_id'), user.get('사번'), user.get('권한'),
                st.session_state.get('hm_user_mode'), st.session_state.get('hm_acting_dept'), scope)
    return prefix + '_' + _request_table_digest(identity)[:18]


def _request_table_ui_state(key, snapshots):
    epoch = st.session_state.get('hm_grid_epoch', 0)
    state = st.session_state.get(key)
    if state is None or state.get('epoch') != epoch:
        state = {'epoch': epoch, 'snapshots': [dict(r) for r in snapshots]}
        st.session_state[key] = state
    return state


def _request_table_complete(result):
    st.session_state.pop(_request_table_pending_key(), None)
    st.session_state['hm_request_table_notice'] = f"{result['count']:,}건 저장 완료"
    refresh()
    st.rerun()


def _request_table_try_commit(user, pending):
    plan, token = pending['plan'], pending['token']
    try:
        result = request_table_commit(user, plan, token)
    except (ValueError, PermissionError) as exc:
        if not plan.get('_write_started'):
            st.session_state.pop(_request_table_pending_key(), None)
            st.error(str(exc))
        else:
            pending['not_saved'] = False
            LOGGER.exception('Request table save response could not be confirmed')
            st.warning('저장 응답을 확인하지 못했습니다. 아래에서 결과를 확인해 주세요. 같은 내용은 자동으로 다시 저장하지 않습니다.')
    except Exception:
        pending['not_saved'] = False
        LOGGER.exception('Request table save response could not be confirmed')
        st.warning('저장 응답을 확인하지 못했습니다. 아래에서 결과를 확인해 주세요. 같은 내용은 자동으로 다시 저장하지 않습니다.')
    else:
        _request_table_complete(result)


def _request_table_ui_gate(user):
    notice = st.session_state.pop('hm_request_table_notice', None)
    if notice:
        st.success(notice)
    pending = st.session_state.get(_request_table_pending_key())
    if not pending:
        return False
    st.warning('이전 신청·처리의 저장 결과를 먼저 확인해 주세요.')
    if pending['plan'].get('owner_id') != user.get('사번'):
        st.caption('저장 당시의 직원·부서로 돌아가 결과를 확인할 수 있습니다.')
        return True
    if st.button('저장 결과 확인', key='hm_request_reconcile'):
        try:
            result = request_table_reconcile(user, pending['plan'], pending['token'])
        except Exception as exc:
            st.error(str(exc) if isinstance(exc, (ValueError, PermissionError)) else '현재 연결로 결과를 확인하지 못했습니다. 다시 확인해 주세요.')
        else:
            if result is not None:
                _request_table_complete(result)
            pending['not_saved'] = True
            st.info('현재 기록에는 저장되지 않았습니다. 같은 작업번호로 다시 저장할 수 있습니다.')
    if pending.get('not_saved') and st.button('같은 내용 다시 저장', key='hm_request_retry', type='primary'):
        pending['plan']['_write_started'] = False
        _request_table_try_commit(user, pending)
    return True


def _request_table_save(user, actions):
    if st.session_state.get(_request_table_pending_key()):
        st.warning('이전 저장 결과를 먼저 확인해 주세요.')
        return
    try:
        plan = request_table_prepare(user, actions)
    except (ValueError, PermissionError) as exc:
        st.error(str(exc))
        return
    pending = {'plan': plan, 'token': uuid.uuid4().hex, 'not_saved': False}
    st.session_state[_request_table_pending_key()] = pending
    _request_table_try_commit(user, pending)


def render_request_table(user, items, department_name, department_code, prefix='hm_request'):
    """Enter quantities directly in catalog rows; blank/zero rows are untouched."""
    if _request_table_ui_gate(user):
        return
    allowed = request_cancel_departments(user)
    if not department_code or department_code not in allowed.values():
        st.info('상단에서 신청할 부서를 선택해 주세요.')
        return
    candidates = [r for r in items if active(r.get('사용여부'))]
    if not candidates:
        st.info('신청할 품목이 없습니다.')
        return
    scope = (department_code, sorted(safe_str(r.get('병원품목ID')) for r in candidates))
    key = _request_table_ui_key(prefix, user, scope)
    state = _request_table_ui_state(key, candidates)
    snapshots = state['snapshots']
    if 'frame' not in state:
        prior = visible_request_history(user, department_code=department_code)
        pending_counts = defaultdict(int)
        for row in prior:
            if row.get('처리상태') in ('신청', '승인', '출고'):
                pending_counts[row.get('병원품목ID')] += 1
        output = []
        for item in snapshots:
            try:
                unit, base, factor = pack_details(item, strict=True)
                packing = f'{factor:,} {base}'
            except ValueError:
                unit, packing = safe_str(item.get('관리단위')), '설정 필요'
            output.append({'품명': item.get('관리품명', ''), '신청수량': None, '단위': unit,
                           '포장': packing, '규격': item.get('관리규격', ''), '신청 비고': '',
                           '진행 중': pending_counts.get(item.get('병원품목ID'), 0),
                           '사용부서': item.get('부서명', ''),
                           '구입처': ' / '.join(dict.fromkeys(safe_str(item.get(f)) for f in ('구입처명1', '구입처명2') if safe_str(item.get(f))))})
        frame = pd.DataFrame(output)
        frame['신청수량'] = pd.array(frame['신청수량'], dtype='Int64')
        state['frame'] = frame
    frame = state['frame']
    st.caption(f'{len(frame):,}품목 · 신청수량을 입력한 행만 저장합니다. 수량은 단위 열 기준입니다.')
    with st.form(key + '_form_' + str(state['epoch'])):
        edited = st.data_editor(frame, hide_index=True, use_container_width=True,
            height=hm_grid_height(len(frame)), row_height=32, num_rows='fixed',
            disabled=[col for col in frame.columns if col not in ('신청수량', '신청 비고')],
            column_config={'품명': st.column_config.TextColumn('품명', width=390),
                '신청수량': _inventory_number_column('신청수량', width=90, min_value=0, max_value=100000000, step=1, format='%d', help='빈칸 또는 0은 신청하지 않습니다.'),
                '단위': _inventory_text_column('단위', width=55),
                '포장': st.column_config.TextColumn('포장', width=90, help='관리단위 1개에 들어 있는 낱개 수량'),
                '규격': st.column_config.TextColumn('규격', width=130),
                '신청 비고': st.column_config.TextColumn('신청 비고', width=180, max_chars=500),
                '진행 중': _inventory_number_column('진행 중', width=75, format='%d', help='아직 완료되지 않은 신청 건수입니다. 중복 신청 여부를 확인하세요.'),
                '사용부서': st.column_config.TextColumn('사용부서', width=110),
                '구입처': st.column_config.TextColumn('구입처', width=110)},
            key=key + '_editor_' + str(state['epoch']))
        save_col, refresh_col, _ = st.columns([1, 1, 5])
        save = save_col.form_submit_button('신청 저장', type='primary', use_container_width=True,
                                           disabled=bool(st.session_state.get('preview_user')))
        reload_table = refresh_col.form_submit_button('새로고침', use_container_width=True)
    if reload_table:
        refresh()
        st.rerun()
    if save:
        try:
            actions = []
            if len(edited) != len(snapshots):
                raise ValueError('표 행이 변경되었습니다. 새로고침해 주세요.')
            for index, item in enumerate(snapshots):
                quantity = _request_table_quantity(edited.iloc[index]['신청수량'], blank=True, zero=True)
                if quantity in (None, 0):
                    continue
                actions.append({'kind': 'new', 'department_code': department_code,
                    'item_id': item['병원품목ID'], 'quantity': quantity,
                    'memo': hm_cell_text(edited.iloc[index]['신청 비고']),
                    'expected_pack': list(pack_details(item, strict=True)),
                    'expected_item': _request_table_item_signature(item)})
            if not actions:
                st.info('신청수량을 입력해 주세요.')
            else:
                _request_table_save(user, actions)
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))


def _request_table_allowed_actions(row, user, permitted):
    if st.session_state.get('preview_user'):
        return []
    master = safe_str(user.get('권한')).upper() == 'MASTER' and not st.session_state.get('hm_user_mode')
    if not master and row.get('부서코드') not in permitted.values():
        return []
    if row.get('처리상태') == '신청':
        result = ['승인', '반려'] if master else []
        if request_cancel_allowed(row, user, departments_map=permitted):
            result.append('취소')
        return result
    return ['수령'] if row.get('처리상태') in ('승인', '출고') else []


def _render_request_processing_grid(user, rows, scope, *, context='main', cancel_only=False):
    key = _request_table_ui_key('hm_request_process_' + context, user, scope)
    state = _request_table_ui_state(key, rows)
    snapshots = state['snapshots']
    if not snapshots:
        st.info('해당 조건의 신청 내역이 없습니다.')
        return
    permitted = request_cancel_departments(user)
    allowed = [_request_table_allowed_actions(row, user, permitted) for row in snapshots]
    if cancel_only:
        allowed = [['취소'] if '취소' in options else [] for options in allowed]
    if 'frame' not in state:
        _, items = catalog()
        lookup = {r['병원품목ID']: r for r in items}
        _, staff = employees()
        people = {r['사번']: r.get('이름', '') for r in staff}
        _, departments_rows = departments()
        names = {r['부서코드']: r['부서명'] for r in departments_rows}
        output = []
        for row, actions in zip(snapshots, allowed):
            item = lookup.get(row.get('병원품목ID'), {})
            shipped = (posint(row.get('출고수량') or row.get('신청수량'))
                       if row.get('출고수량') or '승인' in actions or row.get('처리상태') in ('승인', '출고', '수령완료') else None)
            output.append({'품명': item.get('관리품명') or row.get('병원품목ID', ''),
                '처리': '유지', '신청수량': posint(row.get('신청수량')),
                '출고수량': shipped,
                '단위': row.get('신청단위', ''), '규격': item.get('관리규격', ''),
                '사유·메모': '',
                '상태': {'신청': '신청대기', '승인': '수령대기', '출고': '수령대기', '취소': '취소완료'}.get(row.get('처리상태'), row.get('처리상태', '')),
                '가능 처리': '·'.join(actions) or '조회만',
                '부서': names.get(row.get('부서코드'), row.get('부서코드', '')),
                '신청자': people.get(row.get('신청자사번'), row.get('신청자사번', '')),
                '신청일': safe_str(row.get('신청일')).replace('T', ' ')[:16],
                '비고': row.get('비고', ''), '처리 사유': row.get('취소사유') or row.get('반려사유', ''),
                '수령일': safe_str(row.get('수령일')).replace('T', ' ')[:16],
                '취소·반려일': safe_str(row.get('취소일시') or row.get('반려일시')).replace('T', ' ')[:16],
                '처리자': people.get(row.get('취소자사번') or row.get('반려자사번') or row.get('수령자') or row.get('승인자'),
                                     row.get('취소자사번') or row.get('반려자사번') or row.get('수령자') or row.get('승인자') or ''),
                '대리취소 대상': people.get(row.get('대리취소대상사번'), row.get('대리취소대상사번', ''))})
        state['frame'] = pd.DataFrame(output)
        state['frame']['출고수량'] = pd.array(state['frame']['출고수량'], dtype='Int64')
    frame = state['frame'].copy()
    editable_actions = list(dict.fromkeys(action for row_actions in allowed for action in row_actions))
    numbers = {'신청수량', '출고수량'}
    config = {column: st.column_config.TextColumn(column, width=110) for column in frame.columns if column not in numbers}
    config.update({'품명': st.column_config.TextColumn('품명', width=390),
        '처리': st.column_config.SelectboxColumn('처리', options=['유지'] + editable_actions, width=80, required=True,
                                                help='실행할 작업을 선택하고 저장하세요. 유지 행은 처리하지 않습니다.'),
        '신청수량': _inventory_number_column('신청', width=70, format='%d'),
        '출고수량': _inventory_number_column('출고', width=70, min_value=1, max_value=100000000, step=1, format='%d',
                                              help='MASTER가 승인할 때 수정할 수 있습니다. 신청단위 기준 수량입니다.'),
        '단위': _inventory_text_column('단위', width=50),
        '규격': st.column_config.TextColumn('규격', width=115),
        '사유·메모': st.column_config.TextColumn('사유·메모', width=170, max_chars=300, help='취소·반려는 사유를 입력하세요.'),
        '상태': st.column_config.TextColumn('상태', width=85),
        '가능 처리': st.column_config.TextColumn('가능 처리', width=110),
        '부서': st.column_config.TextColumn('부서', width=90),
        '신청자': st.column_config.TextColumn('신청자', width=80),
        '비고': st.column_config.TextColumn('비고', width=180)})
    # Audit columns appear only when the displayed records contain those values.
    empty_audit = [field for field in ('처리 사유', '수령일', '취소·반려일', '처리자', '대리취소 대상')
                   if not any(hm_cell_text(v) for v in frame[field])]
    if empty_audit:
        frame = frame.drop(columns=empty_audit)
    if len({tuple(options) for options in allowed}) == 1:
        frame = frame.drop(columns='가능 처리')
    if not editable_actions:
        shown = frame.drop(columns=['처리', '사유·메모', '가능 처리'], errors='ignore')
        st.dataframe(shown, hide_index=True, use_container_width=True,
                     height=hm_grid_height(len(shown)), row_height=32, column_config=config)
        return
    st.caption(f'{len(frame):,}건 · 처리 셀을 바꾼 행만 저장합니다. 취소·반려는 사유가 필요합니다.')
    editable = ['처리', '사유·메모'] + (['출고수량'] if '승인' in editable_actions else [])
    bulk_action = None
    if not cancel_only and allowed and all('승인' in options for options in allowed):
        bulk_action = '승인'
    elif not cancel_only and allowed and all('수령' in options for options in allowed):
        bulk_action = '수령'
    with st.form(key + '_form_' + str(state['epoch'])):
        edited = st.data_editor(frame, hide_index=True, use_container_width=True,
            height=hm_grid_height(len(frame)), row_height=32, num_rows='fixed',
            disabled=[col for col in frame.columns if col not in editable], column_config=config,
            key=key + '_editor_' + str(state['epoch']))
        save_col, bulk_col, refresh_col, _ = st.columns([1, 1.6, 1, 3.4])
        save = save_col.form_submit_button('처리 저장', type='primary', use_container_width=True)
        bulk_save = bulk_col.form_submit_button(f'표의 {len(snapshots):,}건 모두 {bulk_action}', use_container_width=True,
                                               disabled=len(snapshots) > 500) if bulk_action else False
        reload_table = refresh_col.form_submit_button('새로고침', use_container_width=True)
    if reload_table:
        refresh()
        st.rerun()
    if save or bulk_save:
        try:
            if len(edited) != len(snapshots):
                raise ValueError('표의 행 정보가 변경되었습니다. 새로고침해 주세요.')
            actions = []
            mapping = {'승인': 'approve', '수령': 'receive', '취소': 'cancel', '반려': 'reject'}
            for index, record in enumerate(snapshots):
                selected = hm_cell_text(edited.iloc[index]['처리'])
                if bulk_save:
                    if selected not in ('', '유지', bulk_action):
                        raise ValueError('표의 전체 ' + bulk_action + '과 다른 처리(취소·반려 등)가 입력되어 있습니다. 해당 셀을 확인하거나 처리 저장을 눌러 주세요.')
                    selected = bulk_action
                original_quantity = _request_table_quantity(frame.iloc[index]['출고수량'], blank=True)
                quantity = _request_table_quantity(edited.iloc[index]['출고수량'], blank=True)
                memo = hm_cell_text(edited.iloc[index]['사유·메모'])
                if selected in ('', '유지'):
                    if quantity != original_quantity or memo:
                        raise ValueError('출고수량·사유를 입력한 행의 처리 방법도 선택해 주세요.')
                    continue
                if selected not in allowed[index]:
                    raise PermissionError('이 행에서 가능한 처리 방법은 ' + ('·'.join(allowed[index]) or '조회') + '입니다.')
                if selected != '승인' and quantity != original_quantity:
                    raise ValueError('출고수량은 MASTER 승인 시에만 바꿀 수 있습니다.')
                action = {'kind': mapping[selected], 'request_id': record['신청ID'],
                          'expected_snapshot': _request_table_row_signature(record), 'reason': memo}
                if selected == '승인':
                    action['quantity'] = quantity
                actions.append(action)
            if not actions:
                st.info('처리 셀에서 실행할 작업을 선택해 주세요.')
            else:
                _request_table_save(user, actions)
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))


def _inventory_inline_context(key, rows, data, context):
    """Freeze the table's actual source until refresh, never at submit-time rerun."""
    state = _inventory_ui_state(key)
    signature = _inventory_digest([context, st.session_state.get('hm_grid_epoch', 0)])
    if state.get('context') != signature:
        import copy
        state['view_rows'] = copy.deepcopy(rows)
        state['ledger_data'] = data
        state['context'] = signature
        state['epoch'] += 1
        state['plan'] = None
    return state['view_rows'], state['ledger_data']


def _inventory_inline_row_key(row):
    return safe_str(row['_department_code']) + ':' + safe_str(row['_item_id'])


def _inventory_inline_save(user, key, actions):
    """Prepare and commit on the same explicit form submission."""
    state = _inventory_ui_state(key)
    try:
        _inventory_set_plan(key, user, actions)
    except (ValueError, PermissionError) as exc:
        state['error'] = str(exc)
        return False
    except Exception:
        LOGGER.exception('Inventory inline validation failed')
        state['error'] = '저장 전 확인에 실패했습니다. 입력값을 유지했으니 연결 상태를 확인한 후 다시 저장하세요.'
        return False
    _inventory_ui_commit(key, None, user)
    if st.session_state.get(_inventory_pending_key()):
        st.rerun()
    if st.session_state.get(_inventory_refresh_key()):
        _inventory_ui_gate(user, key)
    return not bool(state.get('error'))


def _inventory_entry_actions(rows, entered, operation_day, kind, data):
    """Convert only filled quantity cells. All IDs and snapshots come from the server."""
    if len(entered) != len(rows):
        raise ValueError('표의 품목 수가 변경되었습니다. 새로고침 후 다시 입력하세요.')
    actions = []
    for row, value in zip(rows, entered):
        usage = _inventory_quantity(value.get('이번 사용량')) if kind in ('combined', 'usage') else None
        count = _inventory_quantity(value.get('실측수량'), allow_zero=True) if kind in ('combined', 'count') else None
        if usage is not None and count is not None:
            raise ValueError(row['품명'] + ': 같은 행에는 이번 사용량 또는 실측수량 중 하나만 입력하세요.')
        if usage is None and count is None:
            continue
        snapshot = row['_snapshot']
        pack = snapshot.get('pack')
        if not pack:
            raise ValueError(row['품명'] + ': 관리단위·포장수량을 먼저 확인하세요.')
        unit = safe_str(value.get('입력단위')).upper()
        permitted = {safe_str(pack[0]).upper(): int(pack[2]), safe_str(pack[1]).upper(): 1}
        if unit not in permitted:
            raise ValueError(row['품명'] + ': 입력단위는 ' + ' 또는 '.join(permitted) + '입니다.')
        quantity = (usage if usage is not None else count) * permitted[unit]
        if quantity > 100000000:
            raise ValueError(row['품명'] + ': 환산한 수량이 100,000,000을 초과합니다.')
        action = {'kind': 'usage' if usage is not None else 'count',
                  'department_code': row['_department_code'], 'item_id': row['_item_id'],
                  'quantity': quantity, 'effective_date': str(operation_day),
                  'memo': safe_str(value.get('비고')), 'expected_pack': list(pack),
                  'expected_snapshot': snapshot['signature']}
        if count is not None:
            reason = safe_str(value.get('실사사유'))
            point = snapshot if str(operation_day) == now()[:10] else inventory_snapshot(
                data, row['_department_code'], row['_item_id'], as_of=str(operation_day))
            if not point.get('known') and not point.get('ambiguous'):
                reason = '초기확인'
            elif not reason and point.get('known') and not point.get('ambiguous') and quantity == point.get('quantity'):
                reason = '일치'
            if not reason:
                raise ValueError(row['품명'] + ': 장부와 실측수량이 다른 이유를 실사사유에서 선택하세요.')
            action['reason'] = reason
        actions.append(action)
    return actions


def _inventory_correction_actions(records, entered):
    if len(records) != len(entered):
        raise ValueError('사용내역 목록이 변경되었습니다. 새로고침 후 다시 입력하세요.')
    changes = []
    for record, value in zip(records, entered):
        quantity = _inventory_quantity(value.get('수정 사용량'), allow_zero=True)
        if quantity is None or quantity == record['quantity']:
            continue
        if not record.get('can_correct') or record.get('source') == 'estimated':
            raise PermissionError(record.get('correction_hint') or '이 사용기록은 현재 계정에서 수정할 수 없습니다.')
        reason = safe_str(value.get('정정 사유'))
        if not reason or len(reason) > 300:
            raise ValueError('수정한 행의 정정 사유를 1~300자로 입력하세요.')
        snapshot = record['_snapshot']
        changes.append((quantity - record['quantity'], {
            'kind': 'correct', 'department_code': record['department_code'], 'item_id': record['item_id'],
            'usage_id': record['usage_id'], 'quantity': quantity, 'effective_date': record['effective_date'],
            'reason': reason, 'memo': record.get('memo', ''), 'expected_revision': record.get('revision'),
            'expected_pack': snapshot.get('pack'), 'expected_snapshot': snapshot['signature']}))
    # Release stock first when several original records for the same item are corrected.
    return [action for _, action in sorted(changes, key=lambda entry: entry[0])]


def _admin_text(value):
    if value is None:
        return ''
    try:
        if pd.isna(value):
            return ''
    except (TypeError, ValueError):
        pass
    return str(value).strip()


def _admin_master():
    require_real_session_write()
    must_master()
    _, rows = sheet_data('Emp')
    matches = [r for r in rows if r.get('사번') == st.session_state.get('employee_id')]
    login = matches[0] if len(matches) == 1 else None
    if not login or not active(login.get('사용여부')) or login.get('권한', '').upper() != 'MASTER':
        raise PermissionError('MASTER 권한을 다시 확인해 주세요.')
    if st.session_state.get('forced_change') or login.get('변경필요') == 'Y':
        raise PermissionError('임시 PIN을 먼저 변경해 주세요.')
    return login


def _admin_pending_key():
    return 'hm_simple_admin_pending_' + safe_str(st.session_state.get('employee_id'))


def _admin_identity_rows(rows, field, sheet):
    result = {}
    for row in rows:
        key = safe_str(row.get(field))
        if not key or key in result:
            raise ValueError(f'{sheet}의 {field} 누락 또는 중복을 확인해 주세요.')
        result[key] = row
    return result


def _admin_patch(sheet, id_field, record, values, headers, *, new=False):
    unknown = set(values) - set(headers)
    if unknown:
        raise ValueError(f'{sheet}에 필요한 열이 없습니다: ' + ', '.join(sorted(unknown)))
    return {'sheet': sheet, 'id_field': id_field, 'id': safe_str(values.get(id_field) or record.get(id_field)),
            'row': int(record.get('_row', 0)), 'headers': list(headers), 'new': bool(new),
            'before': None if new else {key: safe_str(record.get(key)) for key in values},
            'after': {key: safe_str(value) for key, value in values.items()}}


def _admin_transaction_state(plan):
    """Read-only verification after a transport error; never append or update."""
    if plan.get('operator') != safe_str(st.session_state.get('employee_id')):
        raise PermissionError('저장 결과를 확인할 로그인 정보가 다릅니다.')
    cache = {}
    statuses = []
    for patch in plan['patches']:
        sheet = patch['sheet']
        if sheet not in cache:
            cache[sheet] = sheet_data(sheet)
        headers, rows = cache[sheet]
        require_columns(headers, list(patch['after']), sheet)
        matches = [r for r in rows if safe_str(r.get(patch['id_field'])) == patch['id']]
        if len(matches) > 1:
            raise ValueError('저장 결과의 식별번호가 중복되었습니다. 추가 저장 전에 확인해 주세요.')
        current = matches[0] if matches else None
        if current is not None and all(safe_str(current.get(k)) == v for k, v in patch['after'].items()):
            statuses.append('saved')
        elif patch['new'] and current is None:
            statuses.append('not_saved')
        elif not patch['new'] and current is not None and all(
                safe_str(current.get(k)) == v for k, v in patch['before'].items()):
            statuses.append('not_saved')
        else:
            statuses.append('conflict')
    if statuses and all(value == 'saved' for value in statuses):
        return 'saved'
    if statuses and all(value == 'not_saved' for value in statuses):
        return 'not_saved'
    return 'conflict'


def _admin_transact(patches, *, label='변경', result=None):
    """Validate first, then submit every table cell in one RAW values request."""
    require_real_session_write()
    if not patches:
        return 0
    pending_key = _admin_pending_key()
    if st.session_state.get(pending_key):
        raise ValueError('앞선 저장 결과를 먼저 확인해 주세요.')
    plan = {'operator': safe_str(st.session_state.get('employee_id')), 'patches': patches,
            'label': label, 'result': result or {}}
    operations = []
    seen = set()
    capacities = {}
    for patch in patches:
        identity = (patch['sheet'], patch['id_field'], patch['id'])
        if identity in seen or not patch['id'] or patch['row'] < 2:
            raise ValueError('저장할 행의 식별정보를 확인해 주세요.')
        seen.add(identity)
        headers = patch['headers']
        sheet_ref = "'" + patch['sheet'].replace("'", "''") + "'!"
        if patch['new']:
            operations.append({'range': sheet_ref + f'A{patch["row"]}:{colref(len(headers))}{patch["row"]}',
                               'values': [[patch['after'].get(column, '') for column in headers]]})
        else:
            operations.extend({'range': sheet_ref + f'{colref(headers.index(field) + 1)}{patch["row"]}',
                               'values': [[value]]} for field, value in patch['after'].items())
        size = capacities.setdefault(patch['sheet'], [0, len(headers)])
        size[0] = max(size[0], patch['row'])
    # The plan survives an uncertain response so the next action is read-only.
    st.session_state[pending_key] = plan
    for title, (rows, columns) in capacities.items():
        sheet = ws(title)
        if columns > sheet.col_count:
            sheet.add_cols(columns - sheet.col_count)
        if rows > sheet.row_count:
            sheet.add_rows(rows - sheet.row_count)
    book().values_batch_update({'valueInputOption': 'RAW', 'data': operations})
    st.session_state.pop(pending_key, None)
    if result and result.get('pin'):
        st.session_state['issued_pin'] = result['pin']
    refresh()
    return len(patches)


def _admin_gate():
    notice = st.session_state.pop('hm_simple_admin_notice', None)
    if notice:
        st.success(notice)
    key = _admin_pending_key()
    plan = st.session_state.get(key)
    if not plan:
        return True
    st.warning('저장 응답을 확인하지 못했습니다. 결과를 확인하면 이어서 작업할 수 있습니다.')
    if st.button('저장 결과 확인', key='hm_simple_admin_check_result'):
        try:
            result = _admin_transaction_state(plan)
            if result == 'conflict':
                st.error('일부 값이 달라 저장 결과를 확정할 수 없습니다. 중복 저장하지 말고 현재 기록을 확인해 주세요.')
            else:
                st.session_state.pop(key, None)
                if result == 'saved' and plan.get('result', {}).get('pin'):
                    st.session_state['issued_pin'] = plan['result']['pin']
                if result == 'saved':
                    refresh()
                    st.session_state['hm_simple_admin_notice'] = plan['label'] + ' 저장을 확인했습니다.'
                else:
                    st.session_state['hm_simple_admin_notice'] = '저장되지 않은 것을 확인했습니다. 입력 내용을 다시 저장할 수 있습니다.'
                st.rerun()
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
        except Exception:
            LOGGER.exception('Administration save reconciliation failed')
            st.error('저장 결과 조회가 지연되고 있습니다. 잠시 후 다시 확인해 주세요.')
    return False


def _admin_frozen_rows(key, rows):
    """Retain the rows the user actually saw, including on the submit rerun."""
    state_key = key + '_snapshot'
    epoch = st.session_state.get('hm_grid_epoch', 0)
    state = st.session_state.get(state_key)
    if not isinstance(state, dict) or state.get('epoch') != epoch:
        state = {'epoch': epoch, 'rows': [dict(r) for r in rows]}
        st.session_state[state_key] = state
    return state['rows'], key + '_grid_' + str(epoch)


def _admin_replace_tags(value, replacements):
    parts = [token.strip() for token in re.split(r'[,，;\n]', safe_str(value)) if token.strip()]
    replaced = [replacements.get(token, token) for token in parts]
    return ', '.join(dict.fromkeys(replaced)) if replaced != parts else safe_str(value)


def save_admin_table(kind, snapshots, edited_rows, *, create_new=False):
    """Save the changed employee/department cells as one validated batch."""
    if kind not in ('직원', '부서'):
        raise ValueError('관리 대상을 확인해 주세요.')
    employee = kind == '직원'
    sheet = 'Emp' if employee else 'Dept'
    id_field = '사번' if employee else '부서코드'
    fields = ['사번', '이름', '소속부서', '관리부서', '권한', '사용여부'] if employee else list(DEPT_REQUIRED)
    if len(snapshots) != len(edited_rows):
        raise ValueError('표 행이 달라졌습니다. 화면을 다시 조회해 주세요.')
    with request_write_lock(), catalog_write_lock():
        principal = _admin_master()
        headers, rows = sheet_data(sheet)
        require_columns(headers, EMP_REQUIRED if employee else DEPT_REQUIRED, sheet)
        by_id = _admin_identity_rows(rows, id_field, sheet)
        dept_headers, departments_rows = sheet_data('Dept')
        require_columns(dept_headers, DEPT_REQUIRED, 'Dept')
        active_names = {r['부서명'] for r in departments_rows if active(r.get('사용여부'))}
        active_codes = {r['부서코드'] for r in departments_rows if active(r.get('사용여부'))}
        proposed = []
        new_ids = set()
        for snapshot, edited in zip(snapshots, edited_rows):
            edited = {field: _admin_text(edited.get(field)) for field in fields}
            if create_new:
                essential = ('사번', '이름', '소속부서', '관리부서') if employee else ('부서코드', '그룹명', '부서명')
                if not any(edited.get(field) for field in essential):
                    continue
                identifier = edited[id_field]
                if identifier in by_id or identifier in new_ids:
                    raise ValueError('이미 등록되었거나 표 안에서 중복된 ' + id_field + '입니다: ' + identifier)
                new_ids.add(identifier)
                if not re.fullmatch(r'\d{6}' if employee else r'D\d{3,5}', identifier):
                    raise ValueError('사번은 숫자 6자리입니다.' if employee else '새 부서코드는 D001 형식입니다.')
                current = {id_field: identifier}
                changes = dict(edited)
            else:
                identifier = safe_str(snapshot.get(id_field))
                if edited[id_field] != identifier:
                    raise ValueError(id_field + '는 수정할 수 없습니다.')
                current = by_id.get(identifier)
                if not current:
                    raise ValueError('수정할 대상이 없어졌습니다. 다시 조회해 주세요.')
                changes = {field: value for field, value in edited.items()
                           if field != id_field and value != safe_str(snapshot.get(field))}
                if not changes:
                    continue
                if any(safe_str(current.get(field)) != safe_str(snapshot.get(field)) for field in fields):
                    raise ValueError('표시 후 정보가 바뀌었습니다. 다시 조회한 다음 저장해 주세요: ' + identifier)
            candidate = {**current, **changes}
            candidate['사용여부'] = safe_str(candidate.get('사용여부')).upper()
            if candidate['사용여부'] not in ('Y', 'N'):
                raise ValueError('사용여부는 Y 또는 N으로 입력해 주세요: ' + identifier)
            if '사용여부' in changes:
                changes['사용여부'] = candidate['사용여부']
            if employee:
                if not safe_str(candidate.get('이름')):
                    raise ValueError('직원 이름을 입력해 주세요: ' + identifier)
                role = safe_str(candidate.get('권한')).upper()
                if role not in ('USER', 'MASTER'):
                    raise ValueError('직원 권한은 USER 또는 MASTER입니다: ' + identifier)
                if '권한' in changes:
                    changes['권한'] = role
                if identifier == principal['사번'] and (role != 'MASTER' or candidate['사용여부'] == 'N'):
                    raise ValueError('로그인한 MASTER 본인의 권한을 해제하거나 사용중지할 수 없습니다.')
                if (create_new or '소속부서' in changes) and candidate.get('소속부서') not in active_names:
                    raise ValueError('사용 중인 소속부서를 선택해 주세요: ' + identifier)
                if create_new or '관리부서' in changes:
                    managed = department_tags(candidate.get('관리부서'))
                    if managed - (active_names | active_codes | {'전체'}):
                        raise ValueError('관리부서는 사용 중인 부서명 또는 부서코드를 쉼표로 구분해 입력하세요: ' + identifier)
                    changes['관리부서'] = ', '.join(sorted(managed))
                changes['최종수정일'] = now()
                if create_new:
                    changes['변경필요'] = 'Y'
            else:
                if not safe_str(candidate.get('부서명')) or not safe_str(candidate.get('그룹명')):
                    raise ValueError('부서명과 그룹명을 입력해 주세요: ' + identifier)
            proposed.append((identifier, current, changes))
        if not proposed:
            return 0
        start_row = max([1] + [int(r.get('_row', 1)) for r in rows]) + 1
        patches = []
        replacements = {}
        if not employee:
            result_rows = {identifier: dict(row) for identifier, row in by_id.items()}
            for identifier, current, changes in proposed:
                result_rows[identifier] = {**current, **changes}
                if not create_new and current.get('부서명') != changes.get('부서명', current.get('부서명')):
                    replacements[current['부서명']] = changes['부서명']
            names = [safe_str(r.get('부서명')) for r in result_rows.values()]
            if len(names) != len(set(names)):
                raise ValueError('부서명은 중복될 수 없습니다.')
            old_groups = {safe_str(r.get('그룹명')) for r in rows}
            new_groups = {safe_str(r.get('그룹명')) for r in result_rows.values()}
            for _, current, changes in proposed:
                if (create_new or '부서명' in changes) and changes.get('부서명') in new_groups:
                    raise ValueError('부서명은 그룹명과 구분되도록 입력해 주세요.')
                if (create_new or '그룹명' in changes) and changes.get('그룹명') in set(names):
                    raise ValueError('그룹명은 부서명과 구분되도록 입력해 주세요.')
            if set(replacements) & old_groups:
                raise ValueError('부서명과 그룹명이 같은 항목은 자동 연결을 바꿀 수 없습니다. 서로 구분되는 이름으로 정리해 주세요.')
            removed_groups = old_groups - new_groups
            if removed_groups:
                _, material_rows = sheet_data('Hospital_Master')
                referenced = set().union(*(department_tags(r.get('부서명')) for r in material_rows))
                if removed_groups & referenced:
                    raise ValueError('품목에서 사용하는 그룹명이 없어집니다. 품목관리의 사용부서를 먼저 조정해 주세요: '
                                     + ', '.join(sorted(removed_groups & referenced)))
        for ordinal, (identifier, current, changes) in enumerate(proposed):
            target = dict(current)
            if create_new:
                target['_row'] = start_row + ordinal
            patches.append(_admin_patch(sheet, id_field, target, changes, headers, new=create_new))
        # Department codes remain stable; name references follow a department rename.
        if replacements:
            emp_headers, emp_rows = sheet_data('Emp')
            require_columns(emp_headers, EMP_REQUIRED, 'Emp')
            for row in emp_rows:
                changes = {}
                affiliation = replacements.get(row.get('소속부서'), row.get('소속부서', ''))
                managed = _admin_replace_tags(row.get('관리부서'), replacements)
                if affiliation != safe_str(row.get('소속부서')):
                    changes['소속부서'] = affiliation
                if managed != safe_str(row.get('관리부서')):
                    changes['관리부서'] = managed
                if changes:
                    changes['최종수정일'] = now()
                    patches.append(_admin_patch('Emp', '사번', row, changes, emp_headers))
            master_headers, master_rows = sheet_data('Hospital_Master')
            if '부서명' in master_headers:
                for row in master_rows:
                    assigned = _admin_replace_tags(row.get('부서명'), replacements)
                    if assigned == safe_str(row.get('부서명')):
                        continue
                    changes = {'부서명': assigned}
                    if '수정일' in master_headers:
                        changes['수정일'] = now()
                    if '수정자' in master_headers:
                        changes['수정자'] = principal['사번']
                    patches.append(_admin_patch('Hospital_Master', '병원품목ID', row, changes, master_headers))
        _admin_master()
        _admin_transact(patches, label=kind + ' 정보')
        return len(proposed)


def _admin_save_notice(text):
    st.session_state['hm_simple_admin_notice'] = text
    st.rerun()


def issue_admin_pin(employee_id):
    with request_write_lock(), catalog_write_lock():
        principal = _admin_master()
        headers, rows = sheet_data('Emp')
        require_columns(headers, EMP_REQUIRED, 'Emp')
        by_id = _admin_identity_rows(rows, '사번', 'Emp')
        target = by_id.get(safe_str(employee_id))
        if not target or not active(target.get('사용여부')):
            raise ValueError('사용 중인 직원 계정을 선택해 주세요.')
        if target['사번'] == principal['사번']:
            raise ValueError('본인 PIN은 내 정보에서 변경해 주세요.')
        pin = f'{secrets.randbelow(90000000) + 10000000:08d}'
        digest, salt = make_pin(pin)
        values = {'PIN해시': digest, 'PIN솔트': salt, '변경필요': 'Y', '최종수정일': now()}
        _admin_transact([_admin_patch('Emp', '사번', target, values, headers)],
                        label='임시 PIN', result={'pin': (target['사번'], pin)})
        return pin


def render_admin_pin():
    must_master()
    if not _admin_gate():
        return
    _, rows = employees()
    choices = {r['사번']: r for r in rows if active(r.get('사용여부')) and r['사번'] != st.session_state.get('employee_id')}
    if not choices:
        st.info('PIN을 발급할 직원이 없습니다.'); return
    with st.form('hm_simple_pin_form'):
        employee_id = st.selectbox('대상 직원', list(choices), format_func=lambda key: choices[key]['이름'] + ' · ' + key + ' · ' + choices[key]['소속부서'])
        submitted = st.form_submit_button('임시 PIN 발급', type='primary')
    if submitted:
        try:
            issue_admin_pin(employee_id)
            st.success('임시 PIN을 발급했습니다. 직원은 첫 로그인 후 변경해야 합니다.')
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
        except Exception:
            LOGGER.exception('Temporary PIN write failed')
            st.error('발급 응답을 확인하지 못했습니다. 저장 결과를 먼저 확인해 주세요.')
    issued = st.session_state.get('issued_pin')
    if issued:
        st.caption('직원에게 직접 전달한 뒤 PIN 표시를 닫아주세요.')
        st.code(f'사번 {issued[0]} / PIN {issued[1]}')
        if st.button('PIN 표시 닫기', key='hm_simple_pin_close'):
            st.session_state.pop('issued_pin', None)
            st.rerun()


def save_staff_requests(user, rows, batch_id):
    if not safe_str(batch_id) or len(safe_str(batch_id)) > 100:
        raise ValueError('요청 식별정보를 다시 생성해 주세요.')
    with request_write_lock(), catalog_write_lock():
        require_real_session_write()
        principal = workflow_principal(user)
        _, login_rows = sheet_data('Emp')
        login_matches = [r for r in login_rows if r.get('사번') == st.session_state.get('employee_id')]
        if len(login_matches) != 1 or not active(login_matches[0].get('사용여부')):
            raise PermissionError('로그인 권한을 다시 확인해 주세요.')
        if st.session_state.get('forced_change') or principal.get('변경필요') == 'Y' or login_matches[0].get('변경필요') == 'Y':
            raise PermissionError('임시 PIN을 먼저 변경해 주세요.')
        deps = request_cancel_departments(principal, fresh=True)
        headers, existing = sheet_data('Hospital_Staff_Request')
        require_columns(headers, STAFF_HEADERS, 'Hospital_Staff_Request')
        by_id = _admin_identity_rows(existing, '요청ID', 'Hospital_Staff_Request')
        payload = []
        for index, raw in enumerate(rows):
            values = {key: _admin_text(raw.get(key)) for key in ('부서', '구분', '대상사번', '대상이름', '비고')}
            if not any(values[field] for field in ('대상사번', '대상이름', '비고')):
                continue
            if values['부서'] not in deps:
                raise PermissionError('담당 부서 안에서 요청해 주세요.')
            if values['구분'] not in ('담당자 추가', '담당자 변경', '담당자 해제'):
                raise ValueError('요청 구분을 선택해 주세요.')
            if not re.fullmatch(r'\d{6}', values['대상사번']) or not values['대상이름']:
                raise ValueError('대상 사번 6자리와 이름을 입력해 주세요.')
            identifier = uuid.uuid5(uuid.NAMESPACE_URL, 'hismedi-staff:' + principal['사번'] + ':' + safe_str(batch_id) + ':' + str(index)).hex
            payload.append({'요청ID': identifier, '요청일시': now(), '부서코드': deps[values['부서']], '요청자사번': principal['사번'],
                            '구분': values['구분'], '대상사번': values['대상사번'], '대상이름': values['대상이름'],
                            '비고': delegated_memo(principal, values['비고'], '담당자 요청'), '상태': '대기'})
        if not payload:
            return 0
        found = [record for record in payload if record['요청ID'] in by_id]
        if found:
            stable_fields = ['부서코드', '요청자사번', '구분', '대상사번', '대상이름', '비고']
            if len(found) != len(payload) or any(safe_str(by_id[row['요청ID']].get(field)) != row[field] for row in found for field in stable_fields):
                raise ValueError('앞선 요청의 저장 내용이 다릅니다. 중복 요청하지 말고 내역을 확인해 주세요.')
            return len(found)
        start = max([1] + [int(row.get('_row', 1)) for row in existing]) + 1
        patches = [_admin_patch('Hospital_Staff_Request', '요청ID', {'_row': start + i, '요청ID': record['요청ID']}, record, headers, new=True)
                   for i, record in enumerate(payload)]
        _admin_transact(patches, label='담당자 요청')
        return len(payload)


def save_staff_decisions(snapshots, edited_rows):
    if len(snapshots) != len(edited_rows):
        raise ValueError('표 행을 다시 확인해 주세요.')
    with request_write_lock(), catalog_write_lock():
        principal = _admin_master()
        headers, rows = sheet_data('Hospital_Staff_Request')
        require_columns(headers, STAFF_HEADERS, 'Hospital_Staff_Request')
        by_id = _admin_identity_rows(rows, '요청ID', 'Hospital_Staff_Request')
        patches = []
        for snapshot, edited in zip(snapshots, edited_rows):
            decision = _admin_text(edited.get('처리'))
            if decision in ('', '유지'):
                continue
            if decision not in ('처리완료', '반려'):
                raise ValueError('처리 결과를 확인해 주세요.')
            current = by_id.get(safe_str(snapshot.get('요청ID')))
            if not current or current.get('상태') != '대기' or any(safe_str(current.get(f)) != safe_str(snapshot.get(f)) for f in STAFF_HEADERS):
                raise ValueError('담당자 요청 내용이나 상태가 변경되었습니다. 다시 조회해 주세요.')
            changes = {'상태': decision, '처리자사번': principal['사번'], '처리일시': now()}
            patches.append(_admin_patch('Hospital_Staff_Request', '요청ID', current, changes, headers))
        _admin_master()
        return _admin_transact(patches, label='담당자 요청 처리')


def _hira_price_number(value):
    from decimal import Decimal, InvalidOperation
    raw = re.sub(r'[\s,₩원]', '', safe_str(value))
    try:
        number = Decimal(raw)
    except InvalidOperation:
        raise ValueError('신규 상한가가 숫자 형식이 아닙니다. 공식정보를 다시 확인해 주세요.') from None
    if not number.is_finite() or number < 0:
        raise ValueError('신규 상한가는 0 이상의 숫자여야 합니다.')
    return number


def save_hira_decisions(snapshots, edited_rows):
    """Apply prices and their approval records in a single spreadsheet request."""
    if len(snapshots) != len(edited_rows):
        raise ValueError('표 행을 다시 확인해 주세요.')
    with request_write_lock(), catalog_write_lock():
        principal = _admin_master()
        change_headers, changes = sheet_data('HIRA_Change')
        require_columns(change_headers, CHANGE_REQUIRED, 'HIRA_Change')
        change_by_id = _admin_identity_rows(changes, '변경ID', 'HIRA_Change')
        master_headers, items = sheet_data('Hospital_Master')
        require_columns(master_headers, MASTER_REQUIRED, 'Hospital_Master')
        by_id = _admin_identity_rows(items, '병원품목ID', 'Hospital_Master')
        patches = []
        approved_ids = set()
        count = 0
        for snapshot, edited in zip(snapshots, edited_rows):
            decision = _admin_text(edited.get('처리'))
            if decision in ('', '유지'):
                continue
            if decision not in ('승인', '반려'):
                raise ValueError('처리는 유지·승인·반려 중에서 선택해 주세요.')
            current = change_by_id.get(safe_str(snapshot.get('변경ID')))
            if not current or current.get('상태') != '대기' or any(safe_str(current.get(f)) != safe_str(snapshot.get(f)) for f in CHANGE_REQUIRED):
                raise ValueError('변경 후보의 내용이나 상태가 바뀌었습니다. 다시 조회해 주세요.')
            stamp = now()
            if decision == '승인':
                field = normalize_hira_change_field(current.get('변경항목'))
                if field != HIRA_PRICE_FIELD or field not in master_headers:
                    raise ValueError('자동 반영은 HIRA 상한금액만 가능합니다.')
                identifier = safe_str(current.get('병원품목ID'))
                item = by_id.get(identifier)
                if not item:
                    raise ValueError('변경 대상 품목이 없습니다: ' + identifier)
                if identifier in approved_ids:
                    raise ValueError('같은 품목의 상한가 변경은 한 건씩 승인해 주세요: ' + identifier)
                approved_ids.add(identifier)
                if safe_str(item.get(field)) != safe_str(current.get('기존값')):
                    raise ValueError('등록 상한가가 변경되었습니다. 다시 비교해 주세요: ' + identifier)
                item_code = safe_str(item.get('Hira_코드') or item.get('OCS_표준코드')).upper()
                change_code = safe_str(current.get('Hira_코드')).upper()
                if not item_code or item_code != change_code:
                    raise ValueError('품목의 HIRA 연결 코드가 변경되었습니다. 다시 비교해 주세요: ' + identifier)
                _hira_price_number(current.get('신규값'))
                effective = hira_normalized_date(current.get('적용일자'))
                if effective:
                    try:
                        effective_day = datetime.fromisoformat(effective).date()
                    except ValueError:
                        raise ValueError('적용일자 형식을 확인해 주세요: ' + identifier) from None
                    if effective_day > datetime.now(KST).date():
                        raise ValueError('아직 적용일 전인 변경입니다: ' + identifier)
                fields = {field: current['신규값']}
                # Keep the displayed effective date aligned with the approved price.
                if effective and 'Hira_적용일자' in master_headers:
                    fields['Hira_적용일자'] = effective
                if '수정일' in master_headers:
                    fields['수정일'] = stamp
                if '수정자' in master_headers:
                    fields['수정자'] = principal['사번']
                patches.append(_admin_patch('Hospital_Master', '병원품목ID', item, fields, master_headers))
            values = {'상태': decision, '승인자': principal['사번'], '승인일시': stamp, '반영일시': stamp if decision == '승인' else ''}
            patches.append(_admin_patch('HIRA_Change', '변경ID', current, values, change_headers))
            count += 1
        _admin_master()
        _admin_transact(patches, label='상한가 변경')
        return count


def save_hira_candidates(candidates):
    with request_write_lock(), catalog_write_lock():
        _admin_master()
        headers, rows = sheet_data('HIRA_Change')
        require_columns(headers, CHANGE_REQUIRED, 'HIRA_Change')
        _admin_identity_rows(rows, '변경ID', 'HIRA_Change')
        master_headers, items = sheet_data('Hospital_Master')
        by_id = _admin_identity_rows(items, '병원품목ID', 'Hospital_Master')
        keys = {(r['병원품목ID'], normalize_hira_change_field(r.get('변경항목')), safe_str(r.get('신규값')))
                for r in rows if r.get('상태') == '대기'}
        payload = []
        for raw in candidates:
            field = normalize_hira_change_field(raw.get('변경항목'))
            identifier = safe_str(raw.get('병원품목ID'))
            item = by_id.get(identifier)
            if not item or field != HIRA_PRICE_FIELD or field not in master_headers:
                raise ValueError('상한가 변경 대상 품목을 확인해 주세요.')
            if safe_str(item.get(field)) != safe_str(raw.get('기존값')):
                raise ValueError('조회 후 병원 상한가가 변경되었습니다. 다시 점검해 주세요.')
            code = safe_str(item.get('Hira_코드') or item.get('OCS_표준코드')).upper()
            if not code or code != safe_str(raw.get('Hira_코드')).upper():
                raise ValueError('조회 후 HIRA 연결 코드가 변경되었습니다. 다시 점검해 주세요.')
            _hira_price_number(raw.get('신규값'))
            identity = (identifier, field, safe_str(raw.get('신규값')))
            if identity in keys:
                continue
            keys.add(identity)
            values = {key: safe_str(raw.get(key)) for key in CHANGE_REQUIRED}
            values.update({'변경ID': uuid.uuid4().hex, '발견일시': now(), '병원품목ID': identifier,
                           '변경항목': field, 'Hira_코드': code, '상태': '대기',
                           '승인자': '', '승인일시': '', '반영일시': ''})
            payload.append(values)
        if not payload:
            return 0
        start = max([1] + [int(r.get('_row', 1)) for r in rows]) + 1
        patches = [_admin_patch('HIRA_Change', '변경ID', {'변경ID': row['변경ID'], '_row': start + i}, row, headers, new=True)
                   for i, row in enumerate(payload)]
        _admin_master()
        _admin_transact(patches, label='변경 후보')
        return len(payload)


def _hira_scan_rows(items, codes, selected_id=None):
    """Run the existing official matching/assessment rules and keep one result table."""
    headers, _ = catalog()
    results = []
    for code in codes:
        related = [row for row in items if safe_str(row.get('Hira_코드') or row.get('OCS_표준코드')).upper() == code
                   and (selected_id is None or row['병원품목ID'] == selected_id)]
        try:
            found = official_lookup(code)
        except Exception as exc:
            results.append({'결과': '조회 오류', 'HIRA 코드': code, '검토': str(exc)[:150], '_candidate': None})
            continue
        for item in related:
            base = {'결과': '', '품명': item.get('관리품명', ''), '규격': item.get('관리규격', ''),
                    'HIRA 코드': code, '기존 상한가': catalog_amount(item.get(HIRA_PRICE_FIELD)),
                    '신규 상한가': '', '적용일': '', '검토': '', '_candidate': None}
            matched, reason = hira_resolve_record(found, item, datetime.now(KST).date())
            if matched is None:
                results.append({**base, '결과': '확인 필요', '검토': reason})
                continue
            status, rate, reason = hira_assess_price(item, matched)
            if rate and HIRA_PRICE_FIELD in headers:
                candidate = {'병원품목ID': item['병원품목ID'], 'Hira_코드': code, **rate, '출처': '심평원 공식 OpenAPI'}
                results.append({**base, '결과': '변경 후보', '신규 상한가': catalog_amount(rate.get('신규값')),
                                '적용일': hira_normalized_date(rate.get('적용일자')), '검토': reason, '_candidate': candidate})
            else:
                results.append({**base, '결과': '확인 필요' if status == 'review' else '참고' if status == 'unpriced' else '변동 없음', '검토': reason})
    return results


def render_hira_scan():
    must_master()
    _, items = catalog()
    a, b = st.columns([1.2, 3])
    scope = a.selectbox('점검 범위', ['품목 검색', '전체 보유품목'], key='hm_simple_hira_scope')
    selected_id = None
    if scope == '품목 검색':
        keyword = b.text_input('병원 품명·규격·업체명', key='hm_simple_hira_query', placeholder='예: 카테터')
        matches = search_items(items, keyword, limit=250) if keyword.strip() else []
        choices = {r['병원품목ID']: r for r in matches}
        selected_id = st.selectbox('점검할 품목', list(choices), format_func=lambda identifier: item_label(choices[identifier]),
                                   index=None, placeholder='검색 후 품목을 선택하세요', key='hm_simple_hira_item') if choices else None
        code = safe_str(choices[selected_id].get('Hira_코드') or choices[selected_id].get('OCS_표준코드')).upper() if selected_id else ''
        codes = [code] if re.fullmatch(r'[A-Z0-9-]{4,30}', code) else []
    else:
        all_codes = sorted({safe_str(r.get('Hira_코드') or r.get('OCS_표준코드')).upper() for r in items
                            if re.fullmatch(r'[A-Za-z0-9-]{4,30}', safe_str(r.get('Hira_코드') or r.get('OCS_표준코드')))})
        offset = b.number_input('점검 시작 위치', min_value=0, max_value=max(0, len(all_codes) - 1), step=30, value=0, key='hm_simple_hira_offset')
        codes = all_codes[int(offset):int(offset) + 30]
        st.caption(f'{len(all_codes):,}코드 중 한 번에 30코드씩 점검합니다.')
    if st.button('공식정보 조회·비교', disabled=not codes, key='hm_simple_hira_scan', type='primary'):
        try:
            _admin_master()
            with st.spinner('심평원 공식정보 조회 중…'):
                results = _hira_scan_rows(items, codes, selected_id)
            st.session_state['hm_simple_hira_results'] = results
            st.session_state['hm_simple_hira_result_epoch'] = st.session_state.get('hm_simple_hira_result_epoch', 0) + 1
        except Exception as exc:
            LOGGER.exception('HIRA official manual comparison failed')
            st.error('심평원 조회 실패: ' + str(exc)[:180])
    results = st.session_state.get('hm_simple_hira_results')
    if results is None:
        st.caption('정기 자동점검과 별도로 필요한 품목을 수동 점검할 수 있습니다.')
        return
    if not results:
        st.info('표시할 점검 결과가 없습니다.'); return
    fields = ['처리', '결과', '품명', '규격', '기존 상한가', '신규 상한가', '적용일', '검토', 'HIRA 코드']
    rows = [{**{field: row.get(field, '') for field in fields}, '처리': '대기 등록' if row.get('_candidate') else '보류'} for row in results]
    candidate_count = sum(bool(row.get('_candidate')) for row in results)
    st.caption(f'점검 결과 {len(results)}건 · 변경 후보 {candidate_count}건. 대기 등록 후 변경 승인에서 반영합니다.')
    with st.form('hm_simple_hira_results_form'):
        edited = st.data_editor(pd.DataFrame(rows, columns=fields), hide_index=True, use_container_width=True,
            height=hm_grid_height(len(rows)), row_height=32, num_rows='fixed',
            key='hm_simple_hira_results_grid_' + str(st.session_state.get('hm_simple_hira_result_epoch', 0)),
            disabled=[field for field in fields if field != '처리'],
            column_config={'처리': st.column_config.SelectboxColumn('처리', options=['대기 등록', '보류'], width=110),
                           '품명': st.column_config.TextColumn('품명', width=300), '규격': st.column_config.TextColumn('규격', width=130),
                           '검토': st.column_config.TextColumn('검토', width=260)})
        submitted = st.form_submit_button('변경 후보 저장', type='primary', disabled=not candidate_count)
    if submitted:
        try:
            candidates = []
            for row, action in zip(results, edited.to_dict('records')):
                if action.get('처리') == '대기 등록':
                    if not row.get('_candidate'):
                        raise ValueError('공식 조회에서 확인된 변경 후보만 대기 등록할 수 있습니다.')
                    candidates.append(row['_candidate'])
            count = save_hira_candidates(candidates)
            if count:
                st.session_state.pop('hm_simple_hira_results', None)
                _admin_save_notice(f'변경 후보 {count}건을 승인 대기에 저장했습니다.')
            else:
                st.info('저장할 후보가 없거나 이미 승인 대기에 등록되어 있습니다.')
        except (ValueError, PermissionError) as exc:
            st.error(str(exc))
        except Exception:
            LOGGER.exception('HIRA candidate save failed')
            st.error('저장 응답을 확인하지 못했습니다. 저장 결과를 먼저 확인해 주세요.')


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
            hira_popup()
        elif choice=='상한가 변경관리' and real_master and not delegated:render_hira_changes()
    except (ValueError,PermissionError) as exc:st.error(str(exc))
    except Exception as exc:
        LOGGER.exception('HISMEDI workflow error')
        st.error(f'업무 처리 오류: {type(exc).__name__}. Streamlit 로그를 확인하세요.')
    st.caption('HISMEDI · 치료재료 관리 | PC 전용 · Hospital_Master 통합')

if __name__=='__main__':main()
