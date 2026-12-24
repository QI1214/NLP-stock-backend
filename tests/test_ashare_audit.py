from contextlib import closing
import json
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

if (Path(__file__).resolve().parents[1] / 'backend').is_dir():
    from backend import forecast, intel, market_data as market, research, scanner
else:  # Standalone backend repository
    import forecast, intel, market_data as market, research, scanner


class AuditTests(TestCase):
    def setUp(self):
        for key, value in (('_persistent', False), ('_cache', {}), ('_failures', {})):
            mock = patch.object(market, key, value)
            mock.start()
            self.addCleanup(mock.stop)

    def test_star_and_ordinary_quote_units(self):
        for code, raw, volume, amount in [('688981', '121315', 121315, 13541180),
                                          ('002594', '434', 43400, 3250660)]:
            values = ['0'] * 60
            values[2:7] = [code, '111.62', '111', '111.62', raw]
            values[30] = '20261224092900'
            values[35] = f'111.62/{raw}/{amount}'
            with patch.object(market, '_request', return_value='v="'+'~'.join(values)+'";'):
                quote = market.quote(code)
            self.assertEqual((quote['volume'], quote['amount']), (volume, amount))

    def test_tencent_klines_normalize_once(self):
        for code, v in [('688981', 123), ('600519', 12300)]:
            ident = market.identity(code)
            for period, k, date in [('day','day','2026-12-23'), ('1','m1','202612230935'), ('5','m5','202612230935')]:
                payload = {'data': {ident['tx']: {k: [[date,'10','10','11','9','123.00']]}}}
                with patch.object(market, '_json', return_value=payload):
                    result = market.tx_history(ident, period, 'none', 320)[0]
                self.assertEqual(result[0]['volume'], v)

    def test_sina_minutes_in_shares_and_expiry(self):
        raw = '[{"day":"2026-12-23 09:31:00","open":10,"high":11,"low":9,"close":10,"volume":655}]'
        with patch.object(market, '_request', return_value=raw):
            bars = market.sina_minutes(market.identity('688981'), '1', 320)[0]
        self.assertEqual(bars[0]['volume'], 655)
        with patch.object(market.time,'monotonic',return_value=1000):
            market.cached(('minute',), 15, lambda: {'items':bars}, max_age=300)
        with patch.object(market.time,'monotonic',return_value=1301), self.assertRaises(market.DataUnavailable):
            market.cached(('minute',), 15, lambda: 1/0, max_age=300)

    def test_alternate_flow_converts_wan_excludes_comments(self):
        html = '<title>贵州茅台(600519)资金流向_同花顺</title>历史资金数据一览<table>5日主力净额 大单(主力) 中单 小单'
        html += '<tr><!--<td>1</td>-->' + ''.join(f'<td>{x}</td>' for x in
            ('20261223','10','1%','500','200','-61.18','-1.15%','4','2%','1','1%')) + '</tr></table>'
        with patch.object(market, 'now', return_value='2026-12-24'), patch.object(market, '_request',
                side_effect=[OSError(), html]):
            result = market.fund_flow('600519')
        row = result['items'][0]
        self.assertEqual((row['main'],row['medium'],row['small']),(-611800,40000,10000))
        self.assertIsNone(row['super_large'])
        with patch.object(market, '_request', return_value=html), self.assertRaises(market.DataUnavailable):
            market.ths_flow('002594')

    def test_bse_historical_flow_accepts_bse_page_title_layout(self):
        html = '<title>920982 资金流向 - 同花顺</title>历史资金数据一览<table>5日主力净额 大单(主力) 中单 小单'
        html += '<tr>' + ''.join(f'<td>{value}</td>' for value in
            ('20261223','10','1%','500','200','-61.18','-1.15%','4','2%','1','1%')) + '</tr></table>'
        with patch.object(market, 'now', return_value='2026-12-24'), patch.object(market, '_request',
                side_effect=[OSError('Eastmoney unavailable'), html]):
            result = market.fund_flow('920982')
        self.assertEqual(result['source'], '同花顺历史资金')
        self.assertEqual(result['items'][0]['main'], -611800)
        self.assertNotIn('net', result['items'][0])

    def test_bse_flow_allows_slow_eastmoney_response(self):
        payload = {'data': {'code': '920982', 'klines': [
            '2026-12-23,100,20,30,40,50,1,2,3,4,5,6,7'
        ]}}
        seen = {}
        def request(url, params=None, encoding='utf-8', timeout=8):
            seen['timeout'] = timeout
            return json.dumps(payload)
        with patch.object(market, '_request', side_effect=request):
            result = market.fund_flow('920982')
        self.assertEqual(seen['timeout'], 8)
        self.assertEqual(result['items'][0]['main'], 100)

    def test_financials_skip_undisclosed_and_preserve_zero(self):
        data = '{"result":{"data":[{"SECURITY_CODE":"600519","NOTICE_DATE":"2080-01-01","REPORTDATE":"2079-12-31"},' \
               '{"SECURITY_CODE":"600519","NOTICE_DATE":"2025-04-03","REPORTDATE":"2024-12-31","BASIC_EPS":0,"WEIGHTAVG_ROE":6.5,"YSTZ":-2}]}}'
        with patch.object(market,'_request',return_value=data):
            r = market.with_financials({'symbol':'600519.SS'})
        self.assertEqual((r['eps'],r['roe'],r['revenue_growth'],r['financial_date']),(0,6.5,-2,'2024-12-31'))

    def test_short_name_and_suffix(self):
        rows = [{'name':'华润新能',**market.identity('001248')},{'name':'大普微',**market.identity('301666')}]
        raw = 'v_s_sz001248="51~华润新能源~001248~";v_s_sz301666="51~大普微-UW~301666~";'
        with patch.object(market, '_request', return_value=raw):
            scanner.complete_names(rows)
        self.assertEqual([x['name'] for x in rows], ['华润新能源','大普微-UW'])

    def test_chip_reference_only_when_matching_industry_is_unavailable(self):
        meta = dict(name='集成电路制造', board='BK1329', parents=['半导体','电子'],
                    parent_codes={'半导体':'BK1036'})
        rows = '[{"day":"2025-01-02","close":"100"},{"day":"2025-01-03","close":"103"}]'
        with patch.object(market,'industry',return_value=meta), patch.object(
                market,'sector_history',side_effect=market.DataUnavailable()), patch.object(
                market,'ths_sector_history',side_effect=market.DataUnavailable()), patch.object(
                market,'_request',return_value=rows) as source:
            with self.assertRaises(market.DataUnavailable):
                market.comparison_sector('688981','BK1575',320)
            source.assert_not_called()
            result = market.comparison_sector('688981','BK1329',320)
        self.assertIn('980017',result['name'])
        self.assertIn('参考',result['method_note'])
        self.assertEqual(result['items'][-1]['close'],103)

    def test_report_date_does_not_replace_platform_time(self):
        r = intel.article_dates(dict(source='eastmoney_research',published_at='2026-11-25 00:00',
                                    header='2026 年11 月22 日\n某研报'))
        self.assertEqual(r['report_date'],'2026-11-22')
        self.assertEqual(research.publication(r)[0].day,25)

    def test_duplicate_document_does_not_double_count_or_destroy_source(self):
        with tempfile.TemporaryDirectory() as d, patch.object(intel, 'DB_PATH', str(Path(d)/'db.sqlite3')):
            with closing(intel._connect()) as db, db:
                for i in range(2):
                    db.execute("""INSERT INTO stock_intel(stock_code,query,source,title,raw_content,
                        clean_content,url,content_hash,published_at,fetched_at) VALUES
                        ('600519','600519','eastmoney_news',?,'','', 'https://finance.eastmoney.com/a/123.html',
                         ?,'2026-12-20','2026-12-21')""", ('题目'+','*i,str(i)))
                self.assertEqual(db.execute('select count(*) from stock_intel').fetchone()[0],2)
            self.assertEqual(len(research.report_items('600519')),1)
            self.assertEqual(intel.list_items('600519')['total'],1)
            self.assertEqual(len(intel.detail_items('600519')),1)

    def test_other_stock_headline_does_not_drive_sentiment(self):
        items = [dict(title='甲公司大涨',source='eastmoney_news',full_content='甲公司涨停。乙公司业绩预减。')]
        focused = list(research.company_items(items,'600519','乙公司'))
        self.assertLess(research.polarity(focused[0])[0],0)
        self.assertEqual(list(research.company_items(items,'600519','乙公司',titles_only=True)),[])

    def test_fusion_disables_recent_text_without_news(self):
        bars = [dict(close=100+i%3,volume=100,time=str(i)) for i in range(170)]
        result = forecast.evaluate(bars,{i:[(None,1)] for i in range(25,120)})
        self.assertEqual(result['fusion_weight'],0)
        self.assertTrue(any(row['fusion_weight'] > 0 for row in result['backtest']['records']))
