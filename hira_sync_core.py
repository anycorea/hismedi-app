"""HISMEDI HIRA official API helpers shared by Streamlit and the scheduled check.
No secrets, UI, or network request at import time.
"""
from __future__ import annotations
import re
from decimal import Decimal
import xml.etree.ElementTree as ET
from datetime import date, datetime
from urllib.parse import unquote
import requests

API_URL = 'https://apis.data.go.kr/B551182/mcatInfoService1.2/getPaymentNonPaymentList1.2'

def tidy(x):
    return '' if x is None else str(x).strip()

def norm(x):
    return re.sub(r'[^a-z0-9가-힣]', '', tidy(x).lower().replace('㎖', 'ml').replace('cc', 'ml'))

def norm_money(x):
    return re.sub(r'[\s,₩원]', '', tidy(x))

def iso_date(x):
    s=tidy(x)
    if re.fullmatch(r'\d{8}',s):return f'{s[:4]}-{s[4:6]}-{s[6:]}'
    return s[:10]

def fetch_code(code, key, *, session=None, max_pages=8):
    """Fetch every page up to safety cap. Fail closed on truncated response."""
    code=tidy(code).upper()
    if not re.fullmatch(r'[A-Z0-9-]{4,30}', code): raise ValueError('Invalid official code')
    if not key: raise ValueError('Missing HIRA API key')
    sess=session or requests.Session()
    records=[]
    for page in range(1,max_pages+1):
        res=sess.get(API_URL,params={'ServiceKey':unquote(key),'mcatCd':code,'pageNo':page,'numOfRows':100},timeout=(10,30))
        res.raise_for_status()
        root=ET.fromstring(res.content)
        error=root.findtext('.//resultCode') or ''
        if error and error not in ('00','0','NORMAL_SERVICE','INFO-000'):
            raise RuntimeError(f'HIRA API resultCode {error}')
        batch=[{elem.tag.split('}')[-1]:tidy(elem.text) for elem in item} for item in root.findall('.//item')]
        records.extend(batch)
        total_s=root.findtext('.//totalCount')
        total=int(total_s) if total_s and total_s.isdigit() else None
        if len(batch)<100 or (total is not None and len(records)>=total):break
    else:
        raise RuntimeError(f'HIRA code {code}: paginated response exceeded {max_pages} pages')
    # Defensive local filter: some endpoints ignore the query.
    uniq={}
    for r in records:
        if tidy(r.get('mcatCd')).upper()!=code: continue
        key_tuple=(r.get('mcatCd'),r.get('nomNm'),r.get('itmNm'),r.get('adtStaDd'),r.get('adtEndDd'),r.get('mxUnprc'),r.get('mnfEntpNm'),r.get('payTpNm'),r.get('tmcatPayTpCd'))
        uniq[key_tuple]=r
    return list(uniq.values())

def is_current(raw, today=None):
    today=today or date.today()
    if isinstance(today,date):today=today.isoformat()
    first=iso_date(raw.get('adtStaDd'))
    last=iso_date(raw.get('adtEndDd'))
    return (not first or first<=today) and (not last or last[:4]=='9999' or today<=last)

def resolve_record(records, hospital, today=None):
    """Return (unique official row or None, reason). Never collapse same code/different specs."""
    active=[r for r in records if is_current(r,today)]
    if not active:return None,'현재 적용 가능한 공식정보 없음'
    if len(active)==1:return active[0],''
    specifications=[hospital.get(k,'') for k in ('Hira_규격','관리규격','업체_규격')]
    for spec in specifications:
        if not norm(spec):continue
        matches=[r for r in active if norm(r.get('nomNm'))==norm(spec)]
        if len(matches)==1:return matches[0],''
        if len(matches)>1:active=matches
    return None,'동일 코드의 여러 규격 또는 적용기록: 관리자 직접 확인 필요'

def coverage(*values):
    """Use explicit labels only; undocumented numeric codes are not guessed."""
    for value in values:
        v=re.sub(r'\s+', '', tidy(value))
        if v in ('비급여','비급여대상','인체조직비급여'): return 'nonpay'
        if v in ('급여','급여대상','본인일부부담','전액본인부담','선별급여','100분의100미만본인일부부담','인체조직본인일부부담'): return 'pay'
    return 'unknown'


def ceiling(value):
    raw=norm_money(value)
    if raw in ('','-','—','–'): return 'absent',None
    if re.fullmatch(r'\d+(?:\.\d+)?',raw):
        amount=Decimal(raw)
        return ('absent',None) if amount==0 else ('price',amount)
    return 'invalid',None


def assess_price(hospital, official):
    """Return (status, change, reason); no automatic database updates."""
    old_kind,old=ceiling(hospital.get('Hira_상한금액'))
    new_kind,new=ceiling(official.get('mxUnprc'))
    hc=coverage(hospital.get('Hira_구분'),hospital.get('_급여구분'))
    oc=coverage(official.get('payTpNm'),official.get('kind'),official.get('tmcatPayTpCd'))
    if old_kind=='invalid' or new_kind=='invalid':
        return 'review',None,'병원 상한가 형식 오류' if old_kind=='invalid' else '심평원 상한가 형식 오류'
    if hc!='unknown' and oc!='unknown' and hc!=oc:
        return 'review',None,'급여구분 변경 확인 필요'
    if oc=='nonpay':
        if old_kind=='absent' and new_kind=='absent' and hc!='pay':
            return 'skip',None,''
        return 'review',None,'비급여 품목의 상한가 또는 급여구분 확인 필요'
    if hc=='nonpay' and new_kind=='price':
        return 'review',None,'비급여 품목에 공식 상한가 발생'
    if old_kind=='price' and new_kind=='price':
        if old==new:return 'same',None,''
        return 'change',{'변경항목':'Hira_상한금액','기존값':tidy(hospital.get('Hira_상한금액')),
            '신규값':format(new,'f'),'적용일자':iso_date(official.get('adtStaDd')),
            '고시번호':tidy(official.get('ntcNo'))},''
    if old_kind==new_kind=='absent' and hc=='nonpay' and oc=='unknown':
        # No price on either side; not evidence of a price change. Keep in diagnostics.
        return 'unpriced',None,'공식 급여구분 미확인 · 양쪽 상한가 없음'
    if old_kind==new_kind=='absent' and hc=='unknown' and oc=='unknown':
        return 'unpriced',None,'급여구분 미확인 · 양쪽 상한가 없음'
    return 'review',None,'병원 상한가 미등록' if old_kind=='absent' else '심평원 상한가 미제공'


def price_change(hospital, official):
    return assess_price(hospital,official)[1]
