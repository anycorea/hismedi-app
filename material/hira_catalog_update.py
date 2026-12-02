"""HISMEDI master catalog updater. Default is validation only; no hospital DB access."""
from __future__ import annotations
import argparse, datetime as dt, hashlib, json, re, tempfile, os
from pathlib import Path
from collections import Counter
from urllib.parse import urlparse
import pandas as pd

BASE=Path(__file__).resolve().parent
CSV=BASE/'hira_catalog_index.csv'
META=BASE/'hira_catalog_update_status.json'
CORE=['mcatCd','itmNm','nomNm','unit','mnfEntpNm','impEntpNm','mxUnprc','adtStaDd','adtEndDd','source','kind']
KINDS={'급여_품목(인체조직포함)':'급여','비급여_품목(인체조직포함)':'비급여','100분의100미만본인부담_품목':'급여','정액수가_품목':'정액수가','허가초과_품목':'급여'}
FLAGS=['slfBrdnRtCzaApvYn','slfBrdnRtCzbApvYn','slfBrdnRtCzeApvYn','slfBrdnRtCzfApvYn','essSelPayDpApvYn']
ALIASES={'mcatCd':['코드','치료재료코드'],'itmNm':['품명','품목명'],'nomNm':['규격'],'unit':['단위'],'mnfEntpNm':['제조회사','제조사'],'impEntpNm':['제조·수입업소','제조ㆍ수입업소','수입(판매)업소','수입업소','제조수입업소'],'mxUnprc':['상한금액','상한가','정액수가','금액'],'adtStaDd':['적용일자','적용시작일','적용시작일자'],'adtEndDd':['종료일자','적용종료일','적용종료일자'],'firstRegDd':['최초등재일','최초등재일자'],'mdivCdNm':['중분류'],'mdivCd':['중분류코드'],'matNm':['재질'],'ntcNo':['고시번호'],'remark':['비고']}
for field,letter,rate in zip(FLAGS[:4],'ABEF',[50,80,90,95]):
    ALIASES[field]=[f'본인부담률{rate}/100',f'본인부담률{rate}%',f'본인부담률{letter}인정여부']
ALIASES[FLAGS[-1]]=['중복인정여부','중복인정']
def norm(x): return re.sub(r'[^0-9a-z가-힣%/]','',str(x).lower())
def txt(x):
    if pd.isna(x): return ''
    if isinstance(x,(dt.datetime,dt.date)): return x.strftime('%Y-%m-%d')
    if isinstance(x,float) and x.is_integer(): return str(int(x))
    return str(x).strip()
def dateval(x):
    s=txt(x); m=re.fullmatch(r'(\d{4})[-./]?(\d{1,2})[-./]?(\d{1,2})(?: 00:00:00)?',s)
    if not m:return s
    try:return dt.date(*map(int,m.groups())).isoformat()
    except ValueError:return s

def dates(s):
    out=[]
    for y,m,d in re.findall(r'(20\d{2})[.\-_년 ]+(\d{1,2})[.\-_월 ]+(\d{1,2})',s):
        try:out.append(dt.date(int(y),int(m),int(d)))
        except ValueError:pass
    return out

def parse_book(path, filename, category):
    out=[]; seen=set(); fields_seen=set()
    with pd.ExcelFile(path) as book:
        for sheet in book.sheet_names:
            kinds=[k for k,v in KINDS.items() if v==category and norm(k)==norm(sheet)]
            if not kinds:continue
            kind=kinds[0]; seen.add(kind)
            raw=book.parse(sheet,header=None,dtype=object)
            for i in range(min(20,len(raw))):
                headers=[norm(txt(v)) for v in raw.iloc[i]]
                mapping={key:next((j for j,h in enumerate(headers) if h in {norm(a) for a in aliases}),None) for key,aliases in ALIASES.items()}
                if mapping['mcatCd'] is not None and mapping['itmNm'] is not None:break
            else:raise ValueError(f'헤더 확인 실패: {sheet}')
            required=['mcatCd','itmNm','adtStaDd']
            if category=='급여':required+=['nomNm','unit','mxUnprc','adtEndDd']
            if any(mapping[k] is None for k in required):raise ValueError(f'필수 컬럼 누락: {sheet}')
            fields_seen.update(k for k,v in mapping.items() if v is not None)
            for values in raw.iloc[i+1:].itertuples(index=False,name=None):
                r={k:txt(values[j]) if j is not None else '' for k,j in mapping.items()}
                if not r['mcatCd']:continue
                r['mcatCd']=r['mcatCd'].upper()
                if not re.fullmatch(r'[A-Z0-9-]{4,30}',r['mcatCd']):raise ValueError(f'코드 형식 확인 필요: {sheet}')
                for k in ['adtStaDd','adtEndDd','firstRegDd']:r[k]=dateval(r[k])
                for k in FLAGS:
                    r[k]=r[k].upper()
                    if r[k] not in ('','Y','N','-','—'):raise ValueError(f'인정여부 원본값 검토 필요: {sheet}/{k}')
                r['source']=filename;r['kind']=kind;out.append(r)
    expected={k for k,v in KINDS.items() if v==category}
    if seen!=expected:raise ValueError(f'시트 누락: {expected-seen}')
    if category=='급여' and not set([*FLAGS[:3],FLAGS[-1]])<=fields_seen:raise ValueError('급여 원본 A/B/E/중복인정 헤더 누락')
    return out

PORTAL = 'https://biz.hira.or.kr/popup.ndo?formname=qya_bizcom%3A%3AInfoBank.xfdl&framename=InfoBank'
BOARD = 'BBSMSTR_000000000674'

def parse_listing(raw):
    # Split on SSV separators, not newlines: HTML bodies contain many newlines.
    if not raw.lstrip('\ufeff').upper().startswith('SSV:'):
        raise ValueError('SSV 목록 응답 아님')
    rows=[]; fields=[]; dataset=''; success=False
    for token in raw.split('\x1e'):
        token=token.strip('\r\n')
        if token.startswith('ErrorCode'):
            success=token.partition('=')[2].strip()=='0'
        elif token.startswith('Dataset:'):
            dataset=token.partition(':')[2].strip(); fields=[]
        elif token.startswith('_RowType_'):
            fields=[x.split(':',1)[0] for x in token.split('\x1f')[1:]]
        elif dataset=='dsMain' and token.startswith('N\x1f') and fields:
            values=token.split('\x1f')[1:]
            if len(values)!=len(fields):
                raise ValueError('SSV 컬럼 수 불일치')
            row=dict(zip(fields,values))
            if row.get('bbsId')==BOARD:rows.append(row)
    if not success or not rows:raise ValueError('SSV 목록 정상 응답 확인 실패')
    return rows

def select_master(rows, today):
    candidates=[]
    for row in rows:
        title=row.get('nttSj','')
        if not re.search(r'\(재료대\s*파일\)', title):continue
        if not row.get('atchFileId','').startswith('FILE_'):continue
        m=re.search(r'\((20\d{2})\s*\.\s*(\d{1,2})\s*\.\s*(\d{1,2})\s*\.\s*고시\)',title)
        if not m:continue
        effective=dt.date(*map(int,m.groups()))
        if effective<=today:
            candidates.append((effective,row.get('lastUpdusrPnttm',''),int(row['nttId']),row))
    if not candidates:raise ValueError('적용 가능한 재료대 전체 목록 게시물 없음')
    effective,_,_,row=max(candidates,key=lambda x:x[:3])
    if effective<today.replace(day=1):raise ValueError(f'당월 전체 목록 미확인: {effective}')
    return effective,row

def visible_text(page, text, exact=True):
    for frame in page.frames:
        loc=frame.get_by_text(text,exact=exact)
        for i in range(loc.count()):
            el=loc.nth(i)
            if el.is_visible():return el
    raise RuntimeError(f'화면 항목 확인 실패: {str(text)[:100]}')

def unpack_master(zip_path, folder, effective):
    import zipfile
    result=[]
    with zipfile.ZipFile(zip_path) as z:
        members=z.infolist()
        if len(members)>30 or sum(i.file_size for i in members)>200_000_000:raise ValueError('ZIP 크기 제한 초과')
        if z.testzip():raise ValueError('ZIP 손상')
        for member in members:
            name=Path(member.filename.replace(chr(92),'/')).name
            if not member.flag_bits & 0x800:
                try:name=name.encode('cp437').decode('cp949')
                except (UnicodeError,LookupError):pass
            if Path(name).suffix.lower() not in ('.xlsx','.xls'):continue
            match=re.search(r'파일\s*\((급여|비급여|정액수가)\)',name)
            if not match:continue
            category=match.group(1)
            if effective not in dates(name):raise ValueError(f'첨부 적용일 불일치: {name}')
            if any(r[2]==category for r in result):raise ValueError(f'중복 첨부 분류: {category}')
            path=folder/(category+Path(name).suffix.lower())
            path.write_bytes(z.read(member));result.append((path,name,category))
    if {r[2] for r in result}!={'급여','비급여','정액수가'}:raise ValueError('급여/비급여/정액수가 원본 누락')
    return result

def ssv_payload(fields, values, cookies=None, null_marker=''):
    rs,us='\x1e','\x1f'
    cookies=cookies or {}
    menu='menuId menuNm urlDtlAddr sysCd scnId locToDown hiSysCd bPopupYn seAdtYn formId winId params'.split()
    # Global SSV variables observed in the public portal's normal request.
    # Only fresh session values from this browser context are used.
    globals_=[
        'JSESSIONID='+cookies.get('JSESSIONID','null'),
        'BIZINTERSESSION=',
        'WMONID='+cookies.get('WMONID',''),
        'browserType=Chrome','osVersion=Linux',
        'navigatorName=Chrome','navigatorVersion=132',
    ]
    return rs.join(['SSV:utf-8',*globals_,'Dataset:dsParam', '_RowType_'+us+us.join(f'{k}:STRING(256)' for k in fields),us.join(['N',*[values.get(k, null_marker) for k in fields]]),'Dataset:gdsCurrentMenu','_RowType_'+us+us.join(f'{k}:STRING(256)' for k in menu),'','']).encode('utf-8')

def probe_listing(context, today):
    fields='brdTyBltNo bltNo totCnt currentPage recordCountPerPage firstIndex lastIndex bbsId cbSearchCnd edSearchWrd nttId atchFileId codeId catType01Val catType02Val catType03Val'.split()
    values={'currentPage':'1','recordCountPerPage':'20','firstIndex':'0','lastIndex':'20','bbsId':BOARD,'cbSearchCnd':'all'}
    cookies={c['name']:c['value'] for c in context.cookies('https://biz.hira.or.kr')}
    print('신규 세션 초기화: WMONID 존재=',bool(cookies.get('WMONID')),flush=True)
    response=context.request.post('https://biz.hira.or.kr/qya/bbs/selectComBbsList.ndo',data=ssv_payload(fields,values,cookies),headers={'Content-Type':'text/xml','Accept':'application/xml, text/xml, */*','Referer':PORTAL,'Origin':'https://biz.hira.or.kr','X-Requested-With':'XMLHttpRequest','Cache-Control':'no-cache, no-store','Pragma':'no-cache','Expires':'-1','If-Modified-Since':'Thu, 01 Jun 1970 00:00:00 GMT'},timeout=30000,max_redirects=0)
    body=response.body()
    print('직접 목록 HTTP:',response.status,'응답 길이:',len(body),'SSV 여부:',body.lstrip(b'\xef\xbb\xbf').upper().startswith(b'SSV:'),flush=True)
    if response.status!=200:raise RuntimeError('직접 목록 요청 실패')
    rows=parse_listing(body.decode('utf-8-sig'))
    effective,row=select_master(rows,today)
    print('직접 목록 성공:',len(rows),'건 /',row['nttId'],row['nttSj'],flush=True)
    return effective,row

def wait_visible(page,text,timeout=30000):
    import time
    end=time.monotonic()+timeout/1000
    while time.monotonic()<end:
        try:return visible_text(page,text)
        except RuntimeError:page.wait_for_timeout(500)
    raise RuntimeError(f'화면 항목 확인 실패: {text}')

def download_latest(folder):
    from playwright.sync_api import sync_playwright
    diagnostics=Path('hira_validation');diagnostics.mkdir(exist_ok=True)
    today=dt.datetime.now(dt.timezone(dt.timedelta(hours=9))).date()
    with sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page(accept_downloads=True,locale='ko-KR',viewport={'width':1600,'height':1100})
        page.set_default_timeout(25000)
        events=[]
        def record_response(r):
            u=urlparse(r.url)
            if u.hostname=='biz.hira.or.kr' and (r.status>=400 or u.path.endswith(('.js','.ndo'))):
                events.append({'path':u.path,'status':r.status})
        page.on('response',record_response)
        page.on('pageerror',lambda exc: events.append({'event':'javascript_error','type':type(exc).__name__}))
        page.on('requestfailed',lambda req: events.append({'event':'request_failed','path':urlparse(req.url).path}) )
        try:
            # Establish a fresh public browsing session; never replay captured cookies.
            home=page.goto('https://biz.hira.or.kr/index.do',wait_until='domcontentloaded',timeout=60000)
            print('업무포털 홈 HTTP:',home.status if home else None,flush=True)
            response=page.goto(PORTAL,wait_until='domcontentloaded',timeout=60000)
            print('팝업 HTTP:',response.status if response else None,flush=True)
            if not response or response.status>=400:raise RuntimeError('업무포털 초기 접속 실패')
            try:
                effective,row=probe_listing(page.context,today)
            except Exception as exc:
                print('직접 목록 미확인:',type(exc).__name__,flush=True)
                effective=row=None
            # UI navigation is still required for the normal DEXT5 download.
            menu=wait_visible(page,'치료재료목록파일',60000)
            with page.expect_response(lambda r: '/qya/bbs/selectComBbsList.ndo' in r.url and r.request.method=='POST',timeout=60000) as event:
                menu.click()
            res=event.value
            if res.status!=200:raise RuntimeError(f'목록 HTTP {res.status}')
            ui_effective,ui_row=select_master(parse_listing(res.body().decode('utf-8-sig')),today)
            if row is not None and (ui_effective,ui_row['nttId'])!=(effective,row['nttId']):raise RuntimeError('직접 조회와 화면 조회 게시물 불일치')
            effective,row=ui_effective,ui_row
            title=row['nttSj']; print('선택 게시물:',row['nttId'],title,'수정:',row['lastUpdusrPnttm'],flush=True)
            (diagnostics/'selected.json').write_text(json.dumps({k:row[k] for k in ('nttId','nttSj','lastUpdusrPnttm','atchFileId')},ensure_ascii=False),encoding='utf-8')
            # Use the normal portal UI so the server's download parameters are generated afresh.
            target=wait_visible(page,title,30000)
            with page.expect_response(lambda r: '/qya/bbs/selectComBbsDetail.ndo' in r.url and r.request.method=='POST',timeout=30000) as detail:
                target.dblclick()
            if detail.value.status!=200:raise RuntimeError('게시물 상세 HTTP 오류')
            wait_visible(page,'다운로드',40000)
            # Select the attachment grid header checkbox, scoped to the grid when possible.
            header=None
            for frame in page.frames:
                for loc in [frame.get_by_role('checkbox'),frame.locator('input[type=checkbox]'),frame.locator('[id*="head"][id*="checkbox" i]')]:
                    for i in range(loc.count()):
                        el=loc.nth(i)
                        if el.is_visible():header=el;break
                    if header is not None:break
                if header is not None:break
            if header is None:raise RuntimeError('첨부 전체 선택 체크박스 확인 실패')
            if header.get_attribute('aria-checked')!='true':
                if header.evaluate('(el)=>el.tagName==="INPUT" && el.type==="checkbox"'):header.check()
                else:header.click()
            with page.expect_download(timeout=120000) as download_event:
                visible_text(page,'다운로드').click()
            dl=download_event.value
            if urlparse(dl.url).hostname!='biz.hira.or.kr':raise ValueError('다운로드 출처 확인 실패')
            archive=folder/'master.zip';dl.save_as(archive)
            results=unpack_master(archive,folder,effective)
            return results,effective,PORTAL
        except Exception:
            # Do not save raw HTML, request bodies, cookies or tokens in artifacts.
            try:page.screenshot(path=str(diagnostics/'portal.png'),full_page=True,timeout=10000)
            except Exception:pass
            print('실패 단계: 업무포털 목록/상세/다운로드. portal.png 확인',flush=True)
            print('현재 페이지 제목:',page.title(), '프레임 수:',len(page.frames),flush=True)
            report={'frames':[{'host':urlparse(f.url).hostname,'path':urlparse(f.url).path} for f in page.frames], 'events':events[-150:]}
            (diagnostics/'network_diagnostics.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
            print('네트워크 오류 요약:',json.dumps([e for e in events if e.get('status',0)>=400 or 'event' in e][-15:],ensure_ascii=False),flush=True)
            raise
        finally:browser.close()

def build(old, files, effective):
    old_dates=[d for s in old.source.unique() for d in dates(s)]
    if old_dates and effective<max(old_dates):raise ValueError('이전 버전으로 다운그레이드 금지')
    rows=[]
    for path,name,category in files:rows.extend(parse_book(path,name,category))
    df=pd.DataFrame(rows).fillna('')
    if not set(CORE)<=set(df):raise ValueError('공통 스키마 손상')
    counts=Counter(df.kind); before=Counter(old.kind)
    for k in KINDS:
        if not .85*before[k]<=counts[k]<=1.25*before[k]:raise ValueError(f'분류 건수 이상: {k} {before[k]} -> {counts[k]}')
    for k in ['adtStaDd','adtEndDd']:
        if any(v and not re.fullmatch(r'\d{4}-\d{2}-\d{2}',v) for v in df[k]):raise ValueError(f'날짜 형식 오류: {k}')
    if not df.itmNm.str.strip().all():raise ValueError('품명 누락')
    if not df[FLAGS[:3]+[FLAGS[-1]]].isin(['Y','N']).any().all():raise ValueError('인정여부 실데이터 확인 실패')
    for k in FLAGS:
        if k in old and old[k].isin(['Y','N']).any() and not df[k].isin(['Y','N']).any():
            raise ValueError(f'기존 인정여부 데이터 전체 소실: {k}')
    return df[CORE+[k for k in df if k not in CORE]].sort_values(['kind','mcatCd','nomNm','adtStaDd'],kind='stable').reset_index(drop=True)

def main():
    ap=argparse.ArgumentParser();ap.add_argument('--apply',action='store_true');ap.add_argument('--output',default='hira_validation');args=ap.parse_args()
    old=pd.read_csv(CSV,dtype=str,keep_default_na=False)
    out=Path(args.output);out.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory() as tmp:
        files,effective,url=download_latest(Path(tmp));df=build(old,files,effective)
        candidate=out/'hira_catalog_candidate.csv';df.to_csv(candidate,index=False,encoding='utf-8-sig')
        report={'source_url':url,'effective_date':str(effective),'rows':len(df),'counts':dict(Counter(df.kind)),'flag_values':{k:dict(Counter(df[k])) for k in FLAGS},'sha256':hashlib.sha256(candidate.read_bytes()).hexdigest()}
        (out/'report.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8');print(json.dumps(report,ensure_ascii=False,indent=2))
        if args.apply:
            tmp_csv=CSV.with_suffix('.tmp');tmp_csv.write_bytes(candidate.read_bytes());os.replace(tmp_csv,CSV)
            META.write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
        else:print('검증 모드: 운영 CSV 변경 없음')
if __name__=='__main__':main()
