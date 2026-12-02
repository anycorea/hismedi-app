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
ORIGIN='https://www.hira.or.kr'
LIST=ORIGIN+'/rc/insu/insuadtcrtr/InsuAdtCrtrList.do?pgmid=HIRAA030069000400'
KNOWN=ORIGIN+'/rc/drug/insuadtcrtr/bbsView.do?brdBltNo=53031&brdScnBltNo=4&pgmid=HIRAA030069000400'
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

def allowed(url):return urlparse(url).scheme=='https' and urlparse(url).hostname in ('www.hira.or.kr','hira.or.kr')

def download_latest(folder):
    from playwright.sync_api import sync_playwright
    with sync_playwright() as p:
        browser=p.chromium.launch(headless=True)
        page=browser.new_page(accept_downloads=True,locale='ko-KR')
        page.set_default_timeout(20000)
        # Reopen the official listing directly; never depend on a detail-page button.
        diagnostics=Path('hira_validation');diagnostics.mkdir(exist_ok=True)
        candidates=[]
        today=dt.datetime.now(dt.timezone(dt.timedelta(hours=9))).date()
        try:
            for url in (LIST,):
                try:
                    response=page.goto(url,wait_until='domcontentloaded',timeout=45000)
                    print('Listing:', page.url, 'HTTP', response.status if response else None, flush=True)
                    page.locator('body').wait_for()
                    if not response or response.status >= 400: raise RuntimeError('목록 HTTP 오류')
                    # The official listing defaults to 고시; master files live under 자료실.
                    page.get_by_text(re.compile(r'^자료실\s*\(')).first.click()
                    page.wait_for_timeout(1500)
                    search=page.get_by_placeholder('검색어를 입력하세요',exact=True)
                    search.fill('재료대 파일')
                    page.get_by_text('검색',exact=True).first.click()
                    page.wait_for_timeout(1500)
                    (diagnostics/'listing.html').write_text(page.content(),encoding='utf-8')
                    (diagnostics/'listing.txt').write_text(page.url+'\n'+page.locator('body').inner_text(),encoding='utf-8')
                    for i in range(8):
                        links=page.locator('a').all()
                        for link in links:
                            title=' '.join(link.inner_text().split())
                            if '치료재료' not in title or not re.search(r'재료대\s*파일',title) or ('일부개정' in title and '재료대 파일' not in title):continue
                            ds=dates(title)
                            if ds and max(ds)<=today:candidates.append((max(ds),title))
                        if candidates:break
                        nxt=page.locator('a,button').filter(has_text=re.compile(r'^\s*'+str(i+2)+r'\s*$'))
                        if not nxt.count():break
                        nxt.first.click();page.wait_for_load_state('domcontentloaded');page.wait_for_timeout(600)
                    if candidates:break
                except Exception as exc:print('Listing attempt failed:',type(exc).__name__,str(exc)[:300],flush=True)
            if not candidates:raise RuntimeError('공식 목록에서 적용 가능한 전체 마스터 게시물을 찾지 못했습니다. 진단 파일을 확인하세요.')
            effective,title=max(candidates)
            if effective<today.replace(day=1):raise RuntimeError(f'당월 전체 마스터 미확인: {effective}')
            page.get_by_role('link',name=title,exact=True).first.click();page.wait_for_load_state('domcontentloaded')
            if not allowed(page.url):raise RuntimeError('비공식 출처')
            if '마스터파일' not in page.locator('body').inner_text():raise RuntimeError('마스터파일 분류 확인 실패')
        except Exception:
            (diagnostics/'page.html').write_text(page.content(),encoding='utf-8')
            (diagnostics/'page.txt').write_text(page.url+'\n'+page.locator('body').inner_text()[:20000],encoding='utf-8')
            page.screenshot(path=str(diagnostics/'page.png'),full_page=True)
            raise
        results=[]
        for category in ['급여','비급여','정액수가']:
            links=page.locator('a,button').filter(has_text=re.compile(r'파일\s*\('+category+r'\)'))
            if links.count()!=1:raise RuntimeError(f'{category} 첨부 링크 유일하게 확인되지 않음: {links.count()}')
            with page.expect_download(timeout=60000) as event:links.first.click()
            download=event.value; name=Path(download.suggested_filename).name
            if not allowed(download.url) or Path(name).suffix.lower() not in ('.xls','.xlsx'):raise RuntimeError('공식 엑셀 다운로드 확인 실패')
            path=folder/name;download.save_as(path);results.append((path,name,category))
        url=page.url;browser.close();return results,effective,url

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
