"""Complete paginated Shanghai/Shenzhen/Beijing quote scan, without sample fallback."""
import json
import math
import os
import re
import statistics
import unicodedata
from concurrent.futures import ThreadPoolExecutor, wait
from urllib.parse import urlencode
from urllib.request import Request, ProxyHandler, build_opener

if __package__:
    from . import market_data as market
    from .catalog import indices
    from .trading_status import annotate
else:
    import market_data as market
    from catalog import indices
    from trading_status import annotate

BASE = 'https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/Market_Center.'
PAGE_SIZE = 80


def request(method, params):
    try:
        return _request_once(method, params)
    except ConnectionError:
        return _request_once(method, params)


def _request_once(method, params):
    url = BASE + method + '?' + urlencode(params)
    handlers = [] if os.environ.get('STOCKLENS_MARKET_USE_PROXY') == '1' else [ProxyHandler({})]
    with build_opener(*handlers).open(Request(url, headers={'User-Agent':'Mozilla/5.0', 'Referer':'https://finance.sina.com.cn/'}), timeout=8) as response:
        raw = response.read(2_000_001)
        if len(raw) > 2_000_000:
            raise ValueError('行情响应过大')
        return json.loads(raw.decode('gb18030'))


def normalize(row):
    ident = market.identity(row['code'])
    n = lambda key: market.number(row.get(key))
    price = n('trade')
    # Suspensions remain searchable, but have no tradable quote and are excluded from ranking.
    active = n("volume") != 0 and price is not None and price > 0 and n('changepercent') is not None
    return {'id':'CN:'+ident['code'], **ident, 'name':row['name'], 'name_zh':row['name'],
            'market':'CN','market_name':'A股','currency':'CNY','industry':'A股（未分类）',
            'price':price if active else None,'change':n('pricechange') if active else None,
            'change_percent':n('changepercent') if active else None, 'previous_close':n('settlement'),
            'open':n('open'),'high':n('high'),'low':n('low'),'volume':n('volume'),'turnover':n('amount'),
            'market_cap':n('mktcap')*10000 if n('mktcap') is not None else None,
            'pe_ratio':n('per'),'pb_ratio':n('pb'),'eps':None,'roe':None,'revenue_growth':None,
            'history':[], 'mock':False,'data_status':'real','data_source':'新浪财经沪深京A股扫描',
            'updated_at':row.get('ticktime') or '源未提供时间', 'market_status':'unknown' if active else 'no_quote',
            'stale':False}


def complete_names(rows):
    # The scanner shortens some names to four characters and drops listing flags.
    # Fetch only compact quote identifiers/names, independently of the price snapshot.
    candidates = [r for r in rows if r['name'].startswith(('*ST','ST','C','N')) or
                  (len(r['name']) <= 4 and r['code'].startswith(('68','30','00')))]
    def directory():
        def names(batch):
            expected = {r['tx'] for r in batch}
            raw = market._request('https://qt.gtimg.cn/', {'q': ','.join('s_'+tx for tx in sorted(expected))},
                                  'gb18030', timeout=3)
            return {tx:name for tx,name,code in re.findall(r'v_s_([a-z]{2}\d{6})="[^~"]+~([^~"]+)~(\d{6})~', raw)
                    if tx in expected and tx[2:] == code}
        pool = ThreadPoolExecutor(max_workers=8)
        try:
            tasks = [pool.submit(names, candidates[i:i+150]) for i in range(0,len(candidates),150)]
            done, _ = wait(tasks, timeout=6)
            result = {}
            for task in done:
                if not task.exception():
                    result.update(task.result())
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
        if not result:
            raise ValueError('证券全称暂不可用')
        return {'names':result}
    if not candidates:
        return
    try:
        data = market.cached(('ticker_names',market.now()[:10]), 3600, directory)
    except market.DataUnavailable:
        return
    for row in candidates:
        name = data['names'].get(row['tx'])
        if name and name != row['name'] and name.startswith(row['name'].replace(' ', '')):
            row.update(short_name=row['name'], name=name, name_zh=name, name_source='腾讯证券')


def scan():
    def load():
        count = int(request('getHQNodeStockCount', {'node':'hs_a'}))
        if not 1 <= count <= 12000:
            raise ValueError('全市场股票总数异常')
        pages = math.ceil(count/PAGE_SIZE)

        def page(number):
            rows = request('getHQNodeData', {'page':number,'num':PAGE_SIZE,'sort':'symbol','asc':1,'node':'hs_a','symbol':'','_s_r_a':'page'})
            if not isinstance(rows, list) or not rows:
                raise ValueError(f'第{number}页行情缺失')
            return rows

        pool = ThreadPoolExecutor(max_workers=8)
        futures = [pool.submit(page, number) for number in range(1,pages+1)]
        try:
            _, pending = wait(futures, timeout=30)
            if pending:
                raise ValueError('全市场扫描超过30秒，未将不完整分页当作完整行情')
            batches = [future.result() for future in futures]
        finally:
            pool.shutdown(wait=False, cancel_futures=True)
        rows = [annotate(normalize(row), lookup=True) for batch in batches for row in batch]
        unique = {row['symbol']:row for row in rows}
        end_count = int(request('getHQNodeStockCount', {'node':'hs_a'}))
        if len(unique) != count or end_count != count:
            raise ValueError('全市场分页数量发生变化或重复，请稍后刷新')
        complete_names(list(unique.values()))
        return {'items':list(unique.values()),'total':count,'source':'新浪财经沪深京A股扫描',
                'scope':'all_ashares','complete':True,'source_time_note':'逐股时间为源ticktime；获取时间不是交易日期，分页非原子快照'}
    return market.cached(('ashare_scan_v3',), 60, load, max_age=600)


def search(query='', sort='symbol', page=1, page_size=50, ranking=False):
    page, page_size = int(page), int(page_size)
    if page < 1 or not 1 <= page_size <= 100 or sort not in {'symbol','gainers','losers'}:
        raise ValueError('分页或排序参数不正确')
    data = scan()
    def search_text(value):
        normalized = unicodedata.normalize('NFKC', str(value or '')).lower()
        return ''.join(normalized.split())

    term = search_text(query)
    # Accept the same exchange-qualified codes as the individual quote endpoint.
    try:
        term = market.identity(term)['symbol'].lower()
    except ValueError:
        pass
    rows = [annotate(row, data.get('fetched_at')) for row in data['items']
            if not term or any(term in search_text(row[key]) for key in ('symbol', 'name', 'name_zh', 'code'))]
    if sort != 'symbol' and not term:
        rows = [row for row in rows if row['price'] is not None and row['change_percent'] is not None]
    if ranking:
        rows = [row for row in rows if row['price'] is not None and row['change_percent'] is not None]
    if sort == 'symbol':
        rows.sort(key=lambda row:row['symbol'])
    else:
        # Null quotes sort last in either direction, never as zero percent.
        rows.sort(key=lambda row:(row['change_percent'] is None,
                  -(row['change_percent'] or 0) if sort=='gainers' else (row['change_percent'] or 0), row['symbol']))
    total = len(rows)
    selected = rows[(page-1)*page_size:page*page_size]
    for row in selected:
        row.update(stale=data['stale'], fetched_at=data['fetched_at'], cache_warning=data.get('cache_warning'))
    return {key:value for key,value in data.items() if key != 'items'} | {
        'items':selected,'total':total,'universe_total':data['total'],'page':page,'page_size':page_size,
        'pages':math.ceil(total/page_size),'sort':sort,'mock':False,'errors':[]}


def overview():
    data=scan()
    quoted=[row for row in data['items'] if row['price'] is not None and row['change_percent'] is not None]
    index_rows,index_errors=indices()
    up=sum(row['change_percent']>0 for row in quoted)
    down=sum(row['change_percent']<0 for row in quoted)
    flat=len(quoted)-up-down
    industries={'A股全市场（公开源未提供行业分类）':quoted}
    return {'market':'CN','scope':'all_ashares','complete':True,'source':data['source'],
        'fetched_at':data['fetched_at'],'stale':data['stale'],'cache_warning':data.get('cache_warning'),
        'total':len(quoted),'universe_total':data['total'],'errors':index_errors,'mock':False,
        'items':sorted(quoted,key=lambda row:row['symbol'])[:10], 'indices':index_rows,
        'breadth':{'up':up,'down':down,'flat':flat,'is_sample':False},
        'industry_scope_note':'当前公开扫描源没有稳定行业字段，展示全市场总体变化，不伪造行业分类。',
        'industries':[{'name':name,'count':len(items),'mean_change_percent':statistics.fmean(row['change_percent'] for row in items) if items else None}
                      for name,items in industries.items()]}
