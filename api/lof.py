"""
LOF 基金实时溢价率监测 API (Vercel Python Serverless Function + 本地共用，零第三方依赖)
v2.4 高精度跨日复利 + 亚盘期货 + 精准标的/汇率 + A股实时指数估值版：
- 50 只热门套利 LOF（美股 QDII、原油商品、黄金白银、港股/海外、A 股热门 LOF）
- QDII 净值日（T-2 / 休市 T-3）严格跨日连乘对齐：多日标的 K 线 + 多日汇率序列 + 亚盘期货（防重复计算）
- 精准规则覆盖：501312 10ETF 篮子、501225 70%SOXX+20%中证半导、161226 上期所沪银主力结算价、
  164906 中证 H11136、501025 中证 930792（人民币计价不重算汇率）、165513 黄金主力 GLD、
  160216 60%DBC+40%GLD、160644 45%SOXX+45%恒生科技等
- 国内 A 股 LOF 改为跟踪指数实时盘中估值（替代已 404 停服的天天基金 fundgz 接口）
"""

from __future__ import annotations

import json
import re
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler
from typing import Any

CST = timezone(timedelta(hours=8))

# ==============================================================================
# 50 只热门套利 LOF 基金精准配置表（经 10 日官方净值回测校准）
# legs 元素: (symbol_spec, weight, fx_code, fut_code_or_None, fut_beta)
# ==============================================================================
FUNDS: list[dict[str, Any]] = [
    # ===== 1. 美股 QDII (10只) =====
    {
        "code": "161130", "name": "纳指LOF", "full_name": "易方达纳斯达克100LOF",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "纳指100 (QQQ + NQ期货)",
        "legs": [("us:QQQ", 0.94, "USDCNY", "NQ", 1.0)],
    },
    {
        "code": "161125", "name": "标普500LOF", "full_name": "易方达标普500LOF",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "标普500 (SPY + ES期货)",
        "legs": [("us:SPY", 0.94, "USDCNY", "ES", 1.0)],
    },
    {
        "code": "161128", "name": "标普信息科技", "full_name": "易方达标普信息科技LOF",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "标普科技 (XLK + NQ期货)",
        "legs": [("us:XLK", 0.93, "USDCNY", "NQ", 0.9)],
    },
    {
        "code": "161127", "name": "标普生物科技", "full_name": "易方达标普生物科技LOF",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "标普生科 (XBI + ES期货)",
        "legs": [("us:XBI", 0.93, "USDCNY", "ES", 0.6)],
    },
    {
        "code": "161126", "name": "标普医疗保健", "full_name": "易方达标普医疗保健LOF",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "标普医疗 (XLV + ES期货)",
        "legs": [("us:XLV", 0.93, "USDCNY", "ES", 0.6)],
    },
    {
        "code": "162415", "name": "美国消费LOF", "full_name": "华宝标普美国消费LOF",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "美国消费 (XLY + ES期货)",
        "legs": [("us:XLY", 0.93, "USDCNY", "ES", 0.8)],
    },
    {
        "code": "501225", "name": "全球芯片LOF", "full_name": "景顺长城全球半导体芯片LOF",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "70%SOXX + 20%中证半导 + NQ",
        "legs": [
            ("us:SOXX", 0.70, "USDCNY", "NQ", 0.9),
            ("csi:931865", 0.20, "NONE", None, 0.0),
        ],
        "fallback_legs": [("us:SOXX", 0.85, "USDCNY", "NQ", 0.9)],
    },
    {
        "code": "501312", "name": "海外科技LOF", "full_name": "华宝海外科技LOF",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "10只美股ETF加权篮子 + NQ期货",
        "legs": [
            ("us:ARKK", 0.1848, "USDCNY", "NQ", 0.9),
            ("us:ARKG", 0.1693, "USDCNY", "NQ", 0.9),
            ("us:ARKQ", 0.1015, "USDCNY", "NQ", 0.9),
            ("us:AIQ",  0.0632, "USDCNY", "NQ", 0.9),
            ("us:BOTZ", 0.0505, "USDCNY", "NQ", 0.9),
            ("us:ARKX", 0.0500, "USDCNY", "NQ", 0.9),
            ("us:XLK",  0.0467, "USDCNY", "NQ", 0.9),
            ("us:SMH",  0.0439, "USDCNY", "NQ", 0.9),
            ("us:SOXX", 0.0400, "USDCNY", "NQ", 0.9),
            ("us:QQQ",  0.1501, "USDCNY", "NQ", 0.9),
        ],
        "min_valid_ratio": 0.60,
    },
    {
        "code": "160140", "name": "美国REIT", "full_name": "南方道琼斯美国精选REIT",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "美国REITs (VNQ + ES期货)",
        "legs": [("us:VNQ", 0.92, "USDCNY", "ES", 0.5)],
    },
    {
        "code": "501300", "name": "美元债LOF", "full_name": "海富通全球收益美元债LOF",
        "category": "美股QDII", "type": "qdii_us", "bench_name": "全球美元债 (AGG + 汇率)",
        "legs": [("us:AGG", 0.95, "USDCNY", None, 0.0)],
    },

    # ===== 2. 原油与大宗商品 QDII (8只) =====
    {
        "code": "162411", "name": "华宝油气LOF", "full_name": "华宝标普油气上游股票LOF",
        "category": "原油商品QDII", "type": "qdii_us", "bench_name": "油气上游股票 (XOP + CL期货)",
        "legs": [("us:XOP", 0.93, "USDCNY", "CL", 0.6)],
    },
    {
        "code": "160416", "name": "石油基金LOF", "full_name": "华安标普全球石油LOF",
        "category": "原油商品QDII", "type": "qdii_us", "bench_name": "全球石油股票 (IXC + CL期货)",
        "legs": [("us:IXC", 0.93, "USDCNY", "CL", 0.5)],
    },
    {
        "code": "162719", "name": "石油LOF", "full_name": "广发道琼斯石油指数LOF",
        "category": "原油商品QDII", "type": "qdii_us", "bench_name": "美股油气开采 (IEO + CL期货)",
        "legs": [("us:IEO", 0.93, "USDCNY", "CL", 0.6)],
    },
    {
        "code": "501018", "name": "南方原油LOF", "full_name": "南方原油QDII-FOF-LOF",
        "category": "原油商品QDII", "type": "qdii_commodity", "bench_name": "WTI+布伦特原油 (USO+BNO+CL)",
        "legs": [
            ("us:USO", 0.45, "USDCNY", "CL", 1.0),
            ("us:BNO", 0.45, "USDCNY", "CL", 1.0),
        ],
    },
    {
        "code": "161129", "name": "原油LOF易方达", "full_name": "易方达原油QDII-FOF-LOF",
        "category": "原油商品QDII", "type": "qdii_commodity", "bench_name": "WTI+布伦特原油 (USO+BNO+CL)",
        "legs": [
            ("us:USO", 0.45, "USDCNY", "CL", 1.0),
            ("us:BNO", 0.45, "USDCNY", "CL", 1.0),
        ],
    },
    {
        "code": "160723", "name": "嘉实原油LOF", "full_name": "嘉实原油QDII-FOF-LOF",
        "category": "原油商品QDII", "type": "qdii_commodity", "bench_name": "WTI+布伦特原油 (USO+BNO+CL)",
        "legs": [
            ("us:USO", 0.45, "USDCNY", "CL", 1.0),
            ("us:BNO", 0.45, "USDCNY", "CL", 1.0),
        ],
    },
    {
        "code": "160216", "name": "国泰商品LOF", "full_name": "国泰大宗商品QDII-LOF",
        "category": "原油商品QDII", "type": "qdii_commodity", "bench_name": "大宗商品 (60%DBC + 40%GLD)",
        "legs": [
            ("us:DBC", 0.54, "USDCNY", "CL", 0.5),
            ("us:GLD", 0.36, "USDCNY", "GC", 1.0),
        ],
    },
    {
        "code": "163208", "name": "诺安油气能源", "full_name": "诺安油气能源QDII-FOF-LOF",
        "category": "原油商品QDII", "type": "qdii_us", "bench_name": "全球油气能源 (XLE + CL期货)",
        "legs": [("us:XLE", 0.90, "USDCNY", "CL", 0.5)],
    },

    # ===== 3. 黄金、白银与商品 (6只) =====
    {
        "code": "161226", "name": "国投白银LOF", "full_name": "国投瑞银白银期货LOF",
        "category": "黄金贵金属", "type": "cn_commodity", "bench_name": "上期所沪银主连 (结算价基准·人民币)",
        "legs": [("shfe:AG0", 0.98, "NONE", None, 0.0)],
    },
    {
        "code": "164701", "name": "汇添富黄金LOF", "full_name": "汇添富黄金及贵金属QDII-LOF",
        "category": "黄金贵金属", "type": "qdii_commodity", "bench_name": "现货黄金 (GLD + GC期货)",
        "legs": [("us:GLD", 0.93, "USDCNY", "GC", 1.0)],
    },
    {
        "code": "160719", "name": "嘉实黄金LOF", "full_name": "嘉实黄金QDII-LOF",
        "category": "黄金贵金属", "type": "qdii_commodity", "bench_name": "现货黄金 (GLD + GC期货)",
        "legs": [("us:GLD", 0.72, "USDCNY", "GC", 1.0)],
    },
    {
        "code": "161116", "name": "黄金主题LOF", "full_name": "易方达黄金主题QDII-LOF",
        "category": "黄金贵金属", "type": "qdii_commodity", "bench_name": "黄金主题 (GLD + GC期货)",
        "legs": [("us:GLD", 0.90, "USDCNY", "GC", 1.0)],
    },
    {
        "code": "165513", "name": "信诚商品LOF", "full_name": "中信保诚全球商品主题LOF",
        "category": "黄金贵金属", "type": "qdii_commodity", "bench_name": "黄金主力配置 (GLD + GC期货)",
        "legs": [("us:GLD", 0.92, "USDCNY", "GC", 1.0)],
    },
    {
        "code": "161815", "name": "银华抗通胀LOF", "full_name": "银华抗通胀主题QDII-LOF",
        "category": "黄金贵金属", "type": "qdii_commodity", "bench_name": "全球抗通胀商品 (DBC + CL期货)",
        "legs": [("us:DBC", 0.88, "USDCNY", "CL", 0.5)],
    },

    # ===== 4. 港股 / 印度 / 海外中概 QDII (10只) =====
    {
        "code": "164824", "name": "印度基金LOF", "full_name": "工银瑞信印度市场LOF",
        "category": "港股/海外QDII", "type": "qdii_us", "bench_name": "印度市场 (INDA + 汇率)",
        "legs": [("us:INDA", 0.92, "USDCNY", None, 0.0)],
    },
    {
        "code": "164906", "name": "中概互联LOF", "full_name": "交银中证海外中国互联网LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "中证海外中国互联网 (H11136·人民币)",
        "legs": [("csi:H11136", 0.93, "NONE", None, 0.0)],
        "fallback_legs": [
            ("us:KWEB", 0.465, "USDCNY", None, 0.0),
            ("hk:HSTECH", 0.465, "HKDCNYC", None, 0.0),
        ],
    },
    {
        "code": "160644", "name": "港美互联网LOF", "full_name": "鹏华香港美国互联网LOF",
        "category": "港股/海外QDII", "type": "qdii_us", "bench_name": "港美科技 (45%SOXX + 45%恒科)",
        "legs": [
            ("us:SOXX", 0.45, "USDCNY", "NQ", 0.9),
            ("hk:HSTECH", 0.45, "HKDCNYC", None, 0.0),
        ],
    },
    {
        "code": "160717", "name": "恒生国企LOF", "full_name": "嘉实恒生中国企业LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "恒生国企 (HSCEI + 港币中间价)",
        "legs": [("hk:HSCEI", 0.93, "HKDCNYC", None, 0.0)],
    },
    {
        "code": "160924", "name": "恒生指数LOF", "full_name": "大成恒生指数LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "恒生指数 (HSI + 港币中间价)",
        "legs": [("hk:HSI", 0.93, "HKDCNYC", None, 0.0)],
    },
    {
        "code": "161124", "name": "港股小盘LOF", "full_name": "易方达恒生综合小型股LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "恒生小型股 (HSSI + 港币中间价)",
        "legs": [("em:124.HSSI", 0.92, "HKDCNYC", None, 0.0)],
        "fallback_legs": [("hk:HSI", 0.92, "HKDCNYC", None, 0.0)],
    },
    {
        "code": "501301", "name": "香港大盘LOF", "full_name": "华宝恒生中国30LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "香港大盘 (HSCEI + 港币中间价)",
        "legs": [("hk:HSCEI", 0.93, "HKDCNYC", None, 0.0)],
    },
    {
        "code": "501302", "name": "南方恒指LOF", "full_name": "南方恒生ETF联接LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "恒生指数 (HSI + 港币中间价)",
        "legs": [("hk:HSI", 0.94, "HKDCNYC", None, 0.0)],
    },
    {
        "code": "501021", "name": "香港中小LOF", "full_name": "华宝香港上市中国中小盘LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "香港中小盘 (HSSI + 港币中间价)",
        "legs": [("em:124.HSSI", 0.92, "HKDCNYC", None, 0.0)],
        "fallback_legs": [("hk:HSI", 0.92, "HKDCNYC", None, 0.0)],
    },
    {
        "code": "501025", "name": "香港银行LOF", "full_name": "鹏华中证香港银行LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "中证香港银行 (930792·人民币)",
        "legs": [("csi:930792", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "164705", "name": "汇添富恒生LOF", "full_name": "汇添富恒生指数(QDII-LOF)A",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "恒生指数 (HSI + 港币中间价)",
        "legs": [("hk:HSI", 0.93, "HKDCNYC", None, 0.0)],
    },
    {
        "code": "161831", "name": "银华恒生国企", "full_name": "银华恒生国企指数(QDII-LOF)A",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "恒生国企 (HSCEI + 港币中间价)",
        "legs": [("hk:HSCEI", 0.93, "HKDCNYC", None, 0.0)],
    },
    {
        "code": "501311", "name": "港股通新经济", "full_name": "嘉实港股通新经济指数LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "港股通新经济 (H30533参考·人民币)",
        "legs": [("csi:H30533", 0.93, "NONE", None, 0.0)],
        "fallback_legs": [("hk:HSTECH", 0.93, "HKDCNYC", None, 0.0)],
    },
    {
        "code": "501305", "name": "港股高股息LOF", "full_name": "汇添富港股通高股息LOF",
        "category": "港股/海外QDII", "type": "qdii_hk", "bench_name": "港股通高股息 (930914·人民币)",
        "legs": [("csi:930914", 0.93, "NONE", None, 0.0)],
        "fallback_legs": [("hk:HSI", 0.93, "HKDCNYC", None, 0.0)],
    },

    # ===== 5. A 股热门行业/债券/定开 LOF (28只，跟踪指数实时盘中估值) =====
    {
        "code": "161725", "name": "白酒基金LOF", "full_name": "招商中证白酒指数LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证白酒指数 (399997 实时)",
        "legs": [("cn:0.399997", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "161726", "name": "生物医药LOF", "full_name": "招商国证生物医药LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "国证生物医药 (399441 实时)",
        "legs": [("cn:0.399441", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "161028", "name": "新能源车LOF", "full_name": "富国中证新能源汽车LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "CS新能车指数 (399976 实时)",
        "legs": [("cn:0.399976", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "161024", "name": "军工LOF", "full_name": "富国中证军工指数LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证军工指数 (399967 实时)",
        "legs": [("cn:0.399967", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "161631", "name": "人工智能LOF", "full_name": "融通人工智能指数LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "CS人工智能 (930713 实时)",
        "legs": [("csi:930713", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "161724", "name": "煤炭LOF", "full_name": "招商中证煤炭等权LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证煤炭等权 (399990 实时)",
        "legs": [("cn:0.399990", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "160620", "name": "资源LOF", "full_name": "鹏华中证A股资源产业LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证A股资源 (000805 实时)",
        "legs": [("cn:1.000805", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "160625", "name": "证保LOF", "full_name": "鹏华中证800证券保险LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证800非银 (399966 实时)",
        "legs": [("cn:0.399966", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "160628", "name": "地产LOF", "full_name": "鹏华中证800地产LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证800地产 (399965 实时)",
        "legs": [("cn:0.399965", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "501016", "name": "券商基金LOF", "full_name": "国泰中证申万证券LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证证券公司 (399975 实时)",
        "legs": [("cn:0.399975", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "501029", "name": "红利基金LOF", "full_name": "华宝标普A股红利机会LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "A股红利组合 (中证+深证红利)",
        "legs": [
            ("cn:1.000922", 0.475, "NONE", None, 0.0),
            ("cn:0.399324", 0.475, "NONE", None, 0.0),
        ],
    },
    {
        "code": "501011", "name": "中药LOF", "full_name": "汇添富中证中药ETF联接LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证中药指数 (930641 实时)",
        "legs": [("csi:930641", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "501057", "name": "汇添富新能车", "full_name": "汇添富中证新能源汽车LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "CS新能车指数 (399976 实时)",
        "legs": [("cn:0.399976", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "163406", "name": "兴全合润LOF", "full_name": "兴全合润混合LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "主动偏股 (50%沪深300+50%中证500参考)",
        "legs": [
            ("cn:1.000300", 0.425, "NONE", None, 0.0),
            ("cn:1.000905", 0.425, "NONE", None, 0.0),
        ],
    },
    {
        "code": "161005", "name": "富国天惠LOF", "full_name": "富国天惠成长混合LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "主动偏股 (50%沪深300+50%中证500参考)",
        "legs": [
            ("cn:1.000300", 0.45, "NONE", None, 0.0),
            ("cn:1.000905", 0.45, "NONE", None, 0.0),
        ],
    },
    {
        "code": "161039", "name": "中证1000增强", "full_name": "富国中证1000指数增强LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证1000指数 (000852 实时)",
        "legs": [("cn:1.000852", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "161119", "name": "易方达新综债", "full_name": "易方达中债新综指发起式LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中债/国债指数参考 (000012 实时)",
        "legs": [("cn:1.000012", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "161716", "name": "招商双债LOF", "full_name": "招商双债增强债券LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "双债参考 (80%国债+20%中证转债)",
        "legs": [
            ("cn:1.000012", 0.76, "NONE", None, 0.0),
            ("cn:1.000832", 0.19, "NONE", None, 0.0),
        ],
    },
    {
        "code": "160632", "name": "酒LOF", "full_name": "鹏华中证酒指数LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证酒指数 (399987 实时)",
        "legs": [("cn:0.399987", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "167301", "name": "保险主题LOF", "full_name": "方正富邦保险主题指数LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证保险主题 (399809 实时)",
        "legs": [("cn:0.399809", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "501090", "name": "消费龙头LOF", "full_name": "华宝中证消费龙头LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证消费龙头 (931068 实时)",
        "legs": [("csi:931068", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "161032", "name": "煤炭龙头LOF", "full_name": "富国中证煤炭指数LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证煤炭指数 (399998 实时)",
        "legs": [("cn:0.399998", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "161031", "name": "工业4.0 LOF", "full_name": "富国中证工业4.0指数LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证工业4.0 (399803 实时)",
        "legs": [("cn:0.399803", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "165520", "name": "有色LOF", "full_name": "中信保诚中证800有色LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证有色金属 (000819 实时)",
        "legs": [("cn:1.000819", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "160629", "name": "传媒LOF", "full_name": "鹏华中证传媒指数LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证传媒指数 (399971 实时)",
        "legs": [("cn:0.399971", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "162412", "name": "医疗基金LOF", "full_name": "华宝中证医疗ETF联接LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "中证医疗指数 (399989 实时)",
        "legs": [("cn:0.399989", 0.95, "NONE", None, 0.0)],
    },
    {
        "code": "163417", "name": "兴全合宜LOF", "full_name": "兴全合宜灵活配置混合LOF",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "主动偏股 (50%沪深300+50%中证500参考)",
        "legs": [
            ("cn:1.000300", 0.44, "NONE", None, 0.0),
            ("cn:1.000905", 0.44, "NONE", None, 0.0),
        ],
    },
    {
        "code": "501046", "name": "财通福鑫定开", "full_name": "财通多策略福鑫定开混合",
        "category": "A股热门LOF", "type": "a_share", "bench_name": "定开混合 (50%沪深300+50%中证500参考)",
        "legs": [
            ("cn:1.000300", 0.44, "NONE", None, 0.0),
            ("cn:1.000905", 0.44, "NONE", None, 0.0),
        ],
    },
]

EM_BATCH_SECIDS = [
    # 外盘期货
    "103.NQ00Y", "103.ES00Y", "103.YM00Y", "102.CL00Y", "101.GC00Y", "101.SI00Y",
    # 国内沪银期货
    "113.agm",
    # 港股指数
    "100.HSI", "100.HSCEI", "124.HSTECH", "124.HSSI",
    # 中证跨境与行业指数
    "2.930792", "2.H11136", "2.H30533", "2.930914", "2.931068", "2.931865", "2.930713", "2.930641",
    # A 股沪深指数
    "0.399997", "0.399987", "0.399441", "0.399989", "0.399976", "0.399967", "0.399803",
    "0.399990", "0.399998", "1.000819", "1.000805", "0.399966", "0.399809",
    "0.399965", "0.399975", "1.000922", "0.399324", "1.000852", "1.000300", "1.000905",
    "0.399971", "1.000012", "1.000832",
    # 汇率（离岸 + 央行中间价）
    "133.USDCNH", "120.USDCNYC", "120.HKDCNYC",
]

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "*/*",
}

_CACHE: dict[str, Any] = {"ts": 0.0, "data": None}
CACHE_TTL = 30.0


def _http_get(url: str, timeout: float = 6.0, encoding: str = "utf-8", extra_headers: dict[str, str] | None = None) -> str:
    headers = dict(HEADERS)
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    return raw.decode(encoding, errors="ignore")


def _safe_float(v: Any) -> float | None:
    if v is None:
        return None
    try:
        s = str(v).strip()
        if not s or s in ("--", "-", "null", "None", "nan"):
            return None
        return float(s)
    except (ValueError, TypeError):
        return None


def _market_prefix(code: str) -> str:
    return "sh" if code.startswith(("5", "6")) else "sz"


def _prev_weekday(date_str: str) -> str:
    try:
        dt = datetime.strptime(date_str[:10], "%Y-%m-%d") - timedelta(days=1)
        while dt.weekday() >= 5:
            dt -= timedelta(days=1)
        return dt.strftime("%Y-%m-%d")
    except Exception:
        return ""


def fetch_tencent_quotes(codes: list[str]) -> dict[str, dict[str, Any]]:
    """分批从腾讯财经拉取全部 LOF 场内实时行情"""
    result: dict[str, dict[str, Any]] = {}
    for i in range(0, len(codes), 55):
        batch = codes[i : i + 55]
        symbols = [f"{_market_prefix(c)}{c}" for c in batch]
        url = "https://qt.gtimg.cn/q=" + ",".join(symbols)
        try:
            text = _http_get(url, timeout=6.0, encoding="gbk")
            for line in text.strip().split(";"):
                line = line.strip()
                if not line or '="' not in line:
                    continue
                m = re.search(r'v_(?:sh|sz)(\d{6})="([^"]*)"', line)
                if not m:
                    continue
                code = m.group(1)
                parts = m.group(2).split("~")
                if len(parts) < 38:
                    continue
                price = _safe_float(parts[3])
                prev_close = _safe_float(parts[4])
                if (price is None or price <= 0) and prev_close and prev_close > 0:
                    price = prev_close
                change_pct = _safe_float(parts[32])
                turnover_wan = _safe_float(parts[37])
                result[code] = {
                    "market_name": parts[1],
                    "price": price,
                    "prev_close": prev_close,
                    "change_pct": change_pct,
                    "turnover_wan": turnover_wan,
                    "quote_time": parts[30] if len(parts) > 30 else "",
                }
        except Exception as e:
            print(f"[warn] fetch_tencent_quotes batch failed: {e}")
    return result


def fetch_eastmoney_fund_info(codes: list[str]) -> dict[str, dict[str, Any]]:
    """分批（每批≤45只，避免接口50只上限）从东方财富移动端接口拉取最新官方净值与日期"""
    res: dict[str, dict[str, Any]] = {}
    for i in range(0, len(codes), 45):
        batch = codes[i : i + 45]
        url = (
            "https://fundmobapi.eastmoney.com/FundMNewApi/FundMNFInfo"
            "?pageIndex=1&pageSize=60&plat=Android&appType=ttjj&product=EFund&Version=1"
            "&Fcodes=" + ",".join(batch)
        )
        try:
            text = _http_get(url, timeout=6.0, encoding="utf-8", extra_headers={"Referer": "https://fund.eastmoney.com/"})
            obj = json.loads(text)
            for item in obj.get("Datas") or []:
                code = str(item.get("FCODE", ""))
                if not code:
                    continue
                res[code] = {
                    "nav": _safe_float(item.get("NAV")),
                    "nav_date": item.get("PDATE") or "",
                    "nav_chg": _safe_float(item.get("NAVCHGRT")),
                    "short_name": item.get("SHORTNAME") or "",
                }
        except Exception as e:
            print(f"[warn] fetch_eastmoney_fund_info batch failed: {e}")
    return res


def fetch_eastmoney_purchase_status(code: str) -> dict[str, Any]:
    """从天天基金移动端接口拉取申购状态与单日限额"""
    url = (
        f"https://fundmobapi.eastmoney.com/FundMApi/FundBaseTypeInformation.ashx"
        f"?FCODE={code}&deviceid=Wap&plat=Wap&product=EFund&version=2.0.0"
    )
    try:
        text = _http_get(url, timeout=4.5, encoding="utf-8", extra_headers={"Referer": "https://fund.eastmoney.com/"})
        obj = json.loads(text)
        data = obj.get("Datas") or {}
        sgzt = (data.get("SGZT") or "").strip()
        max_sg = data.get("MAXSG")

        is_paused = "暂停申购" in sgzt
        is_limited = ("限大额" in sgzt) or ("上限" in sgzt)

        limit_str = sgzt or "未知"
        if sgzt == "限大额" and max_sg is not None and str(max_sg).strip() not in ("", "0", "-1"):
            val = _safe_float(max_sg)
            if val and val >= 10000:
                limit_str = f"限购 {val / 10000:g}万"
            elif val:
                limit_str = f"限购 {int(val)}元"

        return {
            "purchase_status": sgzt or "未知",
            "purchase_limit": limit_str,
            "is_paused": is_paused,
            "is_limited": is_limited,
            "nav_fallback": _safe_float(data.get("DWJZ")),
            "nav_date_fallback": data.get("FSRQ") or "",
        }
    except Exception:
        return {"purchase_status": "未知", "purchase_limit": "未知", "is_paused": False, "is_limited": False}


# ==============================================================================
# 多源行情引擎（纯标准库，低延迟，适合 Vercel Serverless 30s 超时限制）
# ==============================================================================
class DashboardMarketEngine:
    def __init__(self) -> None:
        self.em_quotes: dict[str, dict[str, Any]] = {}
        self.sina_futures: dict[str, dict[str, Any]] = {}
        self.sina_shfe: dict[str, dict[str, Any]] = {}
        self.sina_fx_live: dict[str, dict[str, Any]] = {}
        self.tc_fx_live: dict[str, dict[str, Any]] = {}
        self.us_tc_suffix: dict[str, str] = {}
        self.us_tc_live: dict[str, tuple[str, float, str, float]] = {}
        self.series_cache: dict[str, list[tuple[str, float]]] = {}
        self.fx_cache: dict[str, list[tuple[str, float]]] = {}
        self.frankfurter_rates: dict[str, Any] | None = None
        self.tc_kline_blocked: bool = False
        self.yahoo_blocked: bool = False

        self.cn_trade_date: str = ""
        self.cn_prev_date: str = ""
        self.hk_trade_date: str = ""
        self.hk_prev_date: str = ""

    def load_all(self, us_tickers: list[str], csi_codes: list[str], hk_hist_codes: list[str]) -> None:
        """分两阶段并发预热：先批量实时+日历，再并发拉取多日 K 线，总耗时 ~2-4s"""
        with ThreadPoolExecutor(max_workers=8) as pool:
            futs = [
                pool.submit(self._load_em_batch),
                pool.submit(self._load_sina_batch),
                pool.submit(self._load_tencent_meta, us_tickers),
                pool.submit(self._load_prev_trade_dates),
                pool.submit(self._load_fx_history, "USDCNY"),
                pool.submit(self._load_fx_history, "HKDCNY"),
                pool.submit(self._load_shfe_ag0_hist),
            ]
            for f in futs:
                try:
                    f.result()
                except Exception as e:
                    print(f"[warn] bootstrap stage1 err: {e}")

        # 补全交易日兜底
        today_bj = datetime.now(CST).strftime("%Y-%m-%d")
        if not self.cn_trade_date:
            self.cn_trade_date = today_bj
        if not self.hk_trade_date:
            self.hk_trade_date = self.cn_trade_date
        if not self.cn_prev_date:
            self.cn_prev_date = _prev_weekday(self.cn_trade_date)
        if not self.hk_prev_date:
            self.hk_prev_date = _prev_weekday(self.hk_trade_date)

        # 合并当日实时汇率到历史序列
        for fx_code in ("USDCNY", "HKDCNY"):
            self._merge_live_fx(fx_code)
        # 合并沪银主连实时价
        self._merge_live_shfe()

        # 第二阶段：先探针 1 个腾讯 US K 线检查是否 WAF，再并发拉全部美股 ETF + CSI + HK 历史
        probe_list = sorted(set(us_tickers))
        if probe_list:
            first_t = probe_list[0]
            self.series_cache[f"us:{first_t}"] = self._fetch_us_series(first_t)
            rest_us = probe_list[1:]
        else:
            rest_us = []

        with ThreadPoolExecutor(max_workers=10) as pool:
            f_map = {}
            for t in rest_us:
                f_map[pool.submit(self._fetch_us_series, t)] = f"us:{t}"
            for csi in sorted(set(csi_codes)):
                f_map[pool.submit(self._fetch_csi_series, csi)] = f"csi:{csi}"
            for hk in sorted(set(hk_hist_codes)):
                # HSI/HSCEI 多为 T-1 港股 LOF，仅 HSTECH（供 160644/164906 T-2 用）需要预拉多日历史
                if hk == "HSTECH":
                    f_map[pool.submit(self._fetch_hk_series, hk)] = f"hk:{hk}"
                else:
                    em_m = {"HSI": "100.HSI", "HSCEI": "100.HSCEI"}
                    em = self.em_quotes.get(em_m.get(hk, ""))
                    pts_hk = {}
                    if em and self.hk_trade_date:
                        if em.get("prev") and self.hk_prev_date:
                            pts_hk[self.hk_prev_date] = em["prev"]
                        pts_hk[self.hk_trade_date] = em["last"]
                    self.series_cache[f"hk:{hk}"] = sorted(pts_hk.items())
            for fut in as_completed(f_map):
                key = f_map[fut]
                try:
                    self.series_cache[key] = fut.result()
                except Exception:
                    self.series_cache[key] = []

    def _load_em_batch(self) -> None:
        url = (
            "https://push2.eastmoney.com/api/qt/ulist.np/get"
            "?fltt=2&invt=2&fields=f12,f13,f14,f2,f3,f18&secids="
            + ",".join(EM_BATCH_SECIDS)
        )
        obj = json.loads(_http_get(url, timeout=6.0, extra_headers={"Referer": "https://quote.eastmoney.com/"}))
        for x in (obj.get("data") or {}).get("diff") or []:
            secid = f"{x.get('f13')}.{x.get('f12')}"
            last = _safe_float(x.get("f2"))
            prev = _safe_float(x.get("f18"))
            chg = _safe_float(x.get("f3"))
            if last and last > 0:
                self.em_quotes[secid] = {"last": last, "prev": prev, "chg_pct": chg, "name": str(x.get("f14") or secid)}

    def _load_sina_batch(self) -> None:
        syms = [
            "hf_NQ", "hf_ES", "hf_YM", "hf_CL", "hf_GC", "hf_SI",
            "nf_AG0",
            "fx_susdcny", "fx_susdcnh", "fx_shkdcny",
        ]
        text = _http_get("https://hq.sinajs.cn/list=" + ",".join(syms), timeout=6.0, encoding="gbk", extra_headers={"Referer": "https://finance.sina.com.cn/"})
        fx_map = {"fx_susdcny": "USDCNY", "fx_susdcnh": "USDCNH", "fx_shkdcny": "HKDCNY"}
        for line in text.strip().splitlines():
            m = re.search(r'hq_str_([^=]+)="([^"]*)"', line)
            if not m or not m.group(2):
                continue
            sym, raw = m.group(1), m.group(2)
            parts = raw.split(",")
            if sym.startswith("hf_") and len(parts) >= 13:
                code = sym[3:]
                last = _safe_float(parts[0])
                prev_s = _safe_float(parts[7])
                dt = parts[12].strip()[:10]
                if last and prev_s and prev_s > 0 and len(dt) == 10:
                    self.sina_futures[code] = {
                        "last": last,
                        "prev_settle": prev_s,
                        "chg_pct": (last / prev_s - 1.0) * 100.0,
                        "date": dt,
                        "time": parts[6] if len(parts) > 6 else "",
                    }
            elif sym == "nf_AG0" and len(parts) >= 18:
                last = _safe_float(parts[8]) or _safe_float(parts[6])
                prev_s = _safe_float(parts[10])
                dt = parts[17].strip()[:10]
                if last and prev_s and prev_s > 0 and len(dt) == 10:
                    self.sina_shfe["AG0"] = {"last": last, "prev_settle": prev_s, "date": dt}
            elif sym in fx_map and len(parts) >= 10:
                last = _safe_float(parts[1])
                prev = _safe_float(parts[3])
                dt = parts[-1].strip()[:10]
                if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", dt):
                    dt = datetime.now(CST).strftime("%Y-%m-%d")
                if last and last > 0:
                    self.sina_fx_live[fx_map[sym]] = {"last": last, "prev": prev, "date": dt}

    def _load_tencent_meta(self, us_tickers: list[str]) -> None:
        """一次请求拿齐：sh000300/hkHSI 交易日 + whUSDCNY/whHKDCNY 实时汇率 + 全部美股 ETF 后缀与实时价"""
        syms = ["sh000300", "hkHSI", "whUSDCNY", "whHKDCNY"] + [f"us{t}" for t in sorted(set(us_tickers))]
        text = _http_get("https://qt.gtimg.cn/q=" + ",".join(syms), timeout=6.0, encoding="gbk")
        for line in text.strip().splitlines():
            if '="' not in line:
                continue
            raw = line.split('="', 1)[1].rstrip('";')
            parts = raw.split("~")
            if "v_sh000300=" in line and len(parts) > 30:
                t_raw = parts[30].strip()
                if len(t_raw) >= 8 and t_raw[:8].isdigit():
                    self.cn_trade_date = f"{t_raw[:4]}-{t_raw[4:6]}-{t_raw[6:8]}"
            elif "v_hkHSI=" in line and len(parts) > 30:
                m_d = re.search(r"(\d{4})[-/](\d{2})[-/](\d{2})", parts[30])
                if m_d:
                    self.hk_trade_date = f"{m_d.group(1)}-{m_d.group(2)}-{m_d.group(3)}"
            elif ("v_whUSDCNY=" in line or "v_whHKDCNY=" in line) and len(parts) >= 7:
                key = "USDCNY" if "whUSDCNY" in line else "HKDCNY"
                last = _safe_float(parts[3])
                prev = _safe_float(parts[6])
                dt_raw = parts[5].strip()
                dt = f"{dt_raw[:4]}-{dt_raw[4:6]}-{dt_raw[6:8]}" if len(dt_raw) >= 8 and dt_raw[:8].isdigit() else datetime.now(CST).strftime("%Y-%m-%d")
                if last and last > 0:
                    self.tc_fx_live[key] = {"last": last, "prev": prev, "date": dt}
            elif "v_us" in line and len(parts) > 30 and parts[2]:
                base = parts[2].split(".")[0].upper()
                self.us_tc_suffix[base] = "us" + parts[2]
                curr = _safe_float(parts[3])
                prev = _safe_float(parts[4])
                dm = re.search(r"(\d{4}-\d{2}-\d{2})", parts[30])
                if curr and prev and curr > 0 and prev > 0 and dm:
                    cd = dm.group(1)
                    self.us_tc_live[base] = (_prev_weekday(cd), prev, cd, curr)

    def _load_prev_trade_dates(self) -> None:
        """获取真实的上一 A 股与港股交易日"""
        try:
            u = "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/CN_MarketData.getKLineData?symbol=sh000300&scale=240&ma=no&datalen=5"
            arr = json.loads(_http_get(u, timeout=5.0, extra_headers={"Referer": "https://finance.sina.com.cn/"}))
            if isinstance(arr, list):
                dates = sorted({str(x.get("day") or "")[:10] for x in arr if x.get("day")})
                today_bj = datetime.now(CST).strftime("%Y-%m-%d")
                ref = self.cn_trade_date or today_bj
                cands = [d for d in dates if d < ref]
                if cands:
                    self.cn_prev_date = cands[-1]
        except Exception:
            pass

        try:
            csi_hk = self._fetch_csi_raw("930792")
            if csi_hk:
                today_bj = datetime.now(CST).strftime("%Y-%m-%d")
                ref = self.hk_trade_date or today_bj
                cands = [d for d, _ in csi_hk if d < ref]
                if cands:
                    self.hk_prev_date = cands[-1]
                self.series_cache["_raw_csi_930792"] = csi_hk
        except Exception:
            pass

    def _load_fx_history(self, fx_code: str) -> None:
        sina_sym = "fx_susdcny" if fx_code == "USDCNY" else "fx_shkdcny"
        pts: dict[str, float] = {}
        try:
            u = f"https://vip.stock.finance.sina.com.cn/forex/api/jsonp.php/var=/NewForexService.getDayKLine?symbol={sina_sym}"
            t = _http_get(u, timeout=6.0, extra_headers={"Referer": "https://finance.sina.com.cn/"})
            m = re.search(r'"([^"]+)"', t)
            if m:
                for row in m.group(1).split("|")[-25:]:
                    ps = row.split(",")
                    if len(ps) >= 5:
                        dt, c = ps[0][:10], _safe_float(ps[4])
                        if len(dt) == 10 and c and c > 0:
                            pts[dt] = c
        except Exception:
            pass

        if len(pts) < 3:
            try:
                if self.frankfurter_rates is None:
                    start = (datetime.now(CST) - timedelta(days=30)).strftime("%Y-%m-%d")
                    obj = json.loads(_http_get(f"https://api.frankfurter.app/{start}..?from=USD&to=CNY,HKD", timeout=6.0))
                    self.frankfurter_rates = obj.get("rates") or {}
                for dt, r in (self.frankfurter_rates or {}).items():
                    cny = _safe_float(r.get("CNY"))
                    if not cny:
                        continue
                    if fx_code == "USDCNY":
                        pts[dt] = cny
                    elif fx_code == "HKDCNY" and r.get("HKD"):
                        pts[dt] = cny / float(r["HKD"])
            except Exception:
                pass
        self.fx_cache[fx_code] = sorted(pts.items())

    def _merge_live_fx(self, fx_code: str) -> None:
        pts = dict(self.fx_cache.get(fx_code) or [])
        live = self.tc_fx_live.get(fx_code) or self.sina_fx_live.get(fx_code)
        if live and live.get("last"):
            pts[live["date"]] = live["last"]
        elif fx_code == "USDCNY" and "133.USDCNH" in self.em_quotes:
            pts[datetime.now(CST).strftime("%Y-%m-%d")] = self.em_quotes["133.USDCNH"]["last"]
        self.fx_cache[fx_code] = sorted(pts.items())

    def _load_shfe_ag0_hist(self) -> None:
        pts: dict[str, float] = {}
        try:
            u = "https://stock2.finance.sina.com.cn/futures/api/jsonp.php/var=/InnerFuturesNewService.getDailyKLine?symbol=AG0"
            t = _http_get(u, timeout=6.0, extra_headers={"Referer": "https://finance.sina.com.cn/"})
            m = re.search(r"\((\[.*\])\)", t, re.S)
            if m:
                for x in json.loads(m.group(1))[-25:]:
                    dt = str(x.get("d") or "")[:10]
                    s = _safe_float(x.get("s")) or _safe_float(x.get("c"))
                    if len(dt) == 10 and s and s > 0:
                        pts[dt] = s
        except Exception:
            pass
        self.series_cache["shfe:AG0"] = sorted(pts.items())

    def _merge_live_shfe(self) -> None:
        pts = dict(self.series_cache.get("shfe:AG0") or [])
        live = self.sina_shfe.get("AG0")
        if live:
            if not pts and self.cn_prev_date:
                pts[self.cn_prev_date] = live["prev_settle"]
            pts[live["date"]] = live["last"]
        else:
            em = self.em_quotes.get("113.agm")
            if em and em.get("chg_pct") is not None and self.cn_trade_date:
                denom = 1.0 + em["chg_pct"] / 100.0
                if denom > 0:
                    if not pts and self.cn_prev_date:
                        pts[self.cn_prev_date] = em["last"] / denom
                    pts[self.cn_trade_date] = em["last"]
        self.series_cache["shfe:AG0"] = sorted(pts.items())

    def _fetch_tc_kline(self, tc_sym: str, count: int = 20) -> list[tuple[str, float]]:
        if self.tc_kline_blocked:
            return []
        url = f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?param={tc_sym},day,,,{count},qfq"
        try:
            text = _http_get(url, timeout=5.0)
            if "waf.tencent.com" in text[:300] or text.lstrip().startswith("<"):
                self.tc_kline_blocked = True
                return []
            data = json.loads(text).get("data") or {}
            inner = data.get(tc_sym) if isinstance(data, dict) else None
            if not isinstance(inner, dict):
                return []
            bars = inner.get("qfqday") or inner.get("day") or []
            pts: dict[str, float] = {}
            for b in bars:
                if len(b) >= 3:
                    dt, c = str(b[0])[:10], _safe_float(b[2])
                    if len(dt) == 10 and c and c > 0:
                        pts[dt] = c
            return sorted(pts.items())
        except Exception as e:
            if "501" in str(e) or "403" in str(e):
                self.tc_kline_blocked = True
            return []

    def _fetch_sina_us_kline(self, ticker: str) -> list[tuple[str, float]]:
        url = f"https://stock.finance.sina.com.cn/usstock/api/jsonp_v2.php/var=/US_MinKService.getDailyK?symbol={ticker.lower()}&___qn=3"
        try:
            t = _http_get(url, timeout=6.0, extra_headers={"Referer": "https://finance.sina.com.cn/"})
            m = re.search(r"\((\[.*\])\)", t, re.S)
            if not m:
                return []
            pts: dict[str, float] = {}
            for x in json.loads(m.group(1))[-25:]:
                dt, c = str(x.get("d") or "")[:10], _safe_float(x.get("c"))
                if len(dt) == 10 and c and c > 0:
                    pts[dt] = c
            return sorted(pts.items())
        except Exception:
            return []

    def _fetch_yahoo_kline(self, yahoo_sym: str) -> list[tuple[str, float]]:
        if self.yahoo_blocked:
            return []
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{yahoo_sym}?range=20d&interval=1d"
        try:
            obj = json.loads(_http_get(url, timeout=2.5))
            results = (obj.get("chart") or {}).get("result") or []
            if not results:
                return []
            res = results[0]
            offset = int((res.get("meta") or {}).get("gmtoffset") or -18000)
            tz = timezone(timedelta(seconds=offset))
            ts_list = res.get("timestamp") or []
            closes = ((res.get("indicators") or {}).get("quote") or [{}])[0].get("close") or []
            pts: dict[str, float] = {}
            for ts, c in zip(ts_list, closes):
                if c is not None and c > 0:
                    dt = datetime.fromtimestamp(int(ts), tz=tz).strftime("%Y-%m-%d")
                    pts[dt] = float(c)
            if pts:
                return sorted(pts.items())
        except Exception:
            self.yahoo_blocked = True
        return []

    def _fetch_us_series(self, ticker: str) -> list[tuple[str, float]]:
        tc_sym = self.us_tc_suffix.get(ticker)
        series = self._fetch_tc_kline(tc_sym, count=20) if tc_sym else []
        if not series:
            series = self._fetch_sina_us_kline(ticker)
        if not series:
            series = self._fetch_yahoo_kline(ticker)
        live = self.us_tc_live.get(ticker)
        if live:
            pd_str, pv, cd_str, cv = live
            pts = dict(series)
            if not pts and pd_str:
                pts[pd_str] = pv
            pts[cd_str] = cv
            series = sorted(pts.items())
        return series

    def _fetch_csi_raw(self, idx_code: str) -> list[tuple[str, float]]:
        end_dt = datetime.now(CST).strftime("%Y%m%d")
        start_dt = (datetime.now(CST) - timedelta(days=30)).strftime("%Y%m%d")
        url = f"https://www.csindex.com.cn/csindex-home/perf/index-perf?indexCode={idx_code}&startDate={start_dt}&endDate={end_dt}"
        try:
            obj = json.loads(_http_get(url, timeout=6.0, extra_headers={"Referer": "https://www.csindex.com.cn/"}))
            pts: dict[str, float] = {}
            for r in obj.get("data") or []:
                td = str(r.get("tradeDate") or "")
                c = _safe_float(r.get("close"))
                if len(td) == 8 and c and c > 0:
                    pts[f"{td[:4]}-{td[4:6]}-{td[6:8]}"] = c
            return sorted(pts.items())
        except Exception:
            return []

    def _fetch_csi_series(self, idx_code: str) -> list[tuple[str, float]]:
        # 仅 T-2 基金所需中证指数拉多日历史，T-1 基金直接使用东财批量实时 (prev -> last) 以保极速响应
        need_hist = idx_code in ("H11136", "931865", "930792")
        raw = self.series_cache.get(f"_raw_csi_{idx_code}") or (self._fetch_csi_raw(idx_code) if need_hist else [])
        pts = dict(raw)
        is_hk = idx_code in ("930792", "H11136", "H30533", "930914")
        live_dt = self.hk_trade_date if is_hk else self.cn_trade_date
        prev_dt = self.hk_prev_date if is_hk else self.cn_prev_date
        em = self.em_quotes.get(f"2.{idx_code}")
        if em and live_dt:
            if not pts and em.get("prev") and prev_dt:
                pts[prev_dt] = em["prev"]
            pts[live_dt] = em["last"]
        return sorted(pts.items())

    def _fetch_hk_series(self, code: str) -> list[tuple[str, float]]:
        em_map = {"HSI": "100.HSI", "HSCEI": "100.HSCEI", "HSTECH": "124.HSTECH"}
        yahoo_map = {"HSI": "^HSI", "HSCEI": "^HSCE", "HSTECH": "3033.HK"}
        pts = dict(self._fetch_tc_kline(f"hk{code}", count=20))
        same_index = True
        if not pts and code == "HSTECH":
            pts = dict(self._fetch_csi_raw("H30533"))
            same_index = False
        if not pts and code in yahoo_map and not self.yahoo_blocked:
            pts = dict(self._fetch_yahoo_kline(yahoo_map[code]))
            same_index = (code != "HSTECH")
        em = self.em_quotes.get(em_map.get(code, ""))
        if em and self.hk_trade_date:
            if not pts:
                if em.get("prev") and self.hk_prev_date:
                    pts[self.hk_prev_date] = em["prev"]
                pts[self.hk_trade_date] = em["last"]
            elif same_index:
                pts[self.hk_trade_date] = em["last"]
            elif em.get("prev") and em["prev"] > 0:
                prev_dates = [d for d in sorted(pts.keys()) if d < self.hk_trade_date]
                base_v = pts[prev_dates[-1]] if prev_dates else list(pts.values())[-1]
                pts[self.hk_trade_date] = base_v * (em["last"] / em["prev"])
        return sorted(pts.items())

    def get_series(self, spec: str) -> list[tuple[str, float]]:
        if spec in self.series_cache:
            return self.series_cache[spec]
        if spec.startswith("cn:"):
            secid = spec[3:]
            em = self.em_quotes.get(secid)
            pts: dict[str, float] = {}
            if em and self.cn_trade_date:
                if em.get("prev") and self.cn_prev_date:
                    pts[self.cn_prev_date] = em["prev"]
                pts[self.cn_trade_date] = em["last"]
            ser = sorted(pts.items())
            self.series_cache[spec] = ser
            return ser
        if spec.startswith("em:"):
            secid = spec[3:]
            em = self.em_quotes.get(secid)
            is_hk = secid.startswith(("124.", "100.H"))
            live_dt = self.hk_trade_date if is_hk else self.cn_trade_date
            prev_dt = self.hk_prev_date if is_hk else self.cn_prev_date
            pts = {}
            if em and live_dt:
                if em.get("prev") and prev_dt:
                    pts[prev_dt] = em["prev"]
                pts[live_dt] = em["last"]
            ser = sorted(pts.items())
            self.series_cache[spec] = ser
            return ser
        return []

    def calc_return_since(self, series: list[tuple[str, float]], nav_date: str) -> tuple[float | None, str, str]:
        if not series:
            return None, "", ""
        latest_date, latest_price = series[-1]
        if nav_date and latest_date <= nav_date:
            return 0.0, latest_date, latest_date
        base_cands = [(d, c) for d, c in series if not nav_date or d <= nav_date]
        base_date, base_close = base_cands[-1] if base_cands else series[0]
        if base_close <= 0:
            return None, "", latest_date
        return (latest_price / base_close) - 1.0, base_date, latest_date

    def calc_fx_return_since(self, fx_code: str, nav_date: str) -> tuple[float, str]:
        if fx_code in ("NONE", "", None):
            return 0.0, "人民币计价，无汇率项"

        # 港股 T-1 优先采用当日 09:15 央行港币中间价
        if fx_code == "HKDCNYC" and self.hk_prev_date and nav_date == self.hk_prev_date:
            em = self.em_quotes.get("120.HKDCNYC")
            if em and em.get("prev") and em["prev"] > 0:
                ret = (em["last"] / em["prev"]) - 1.0
                return ret, f"港币央行中间价 {ret * 100:+.2f}% ({em['last']:.4f})"

        base_fx = "HKDCNY" if fx_code == "HKDCNYC" else fx_code
        series = self.fx_cache.get(base_fx) or []
        ret, bd, ld = self.calc_return_since(series, nav_date)
        if ret is None:
            return 0.0, f"{base_fx} 暂无数据"
        label = "USD/CNY" if base_fx == "USDCNY" else "HKD/CNY"
        return ret, f"{label} {ret * 100:+.2f}% ({bd[5:]}→{ld[5:]} 现价 {series[-1][1]:.4f})"

    def get_futures_overlay(self, fut_code: str | None, etf_last_date: str, nav_date: str) -> tuple[float, str]:
        if not fut_code:
            return 0.0, "无期货叠加"

        info = self.sina_futures.get(fut_code)
        if not info:
            em_map = {"NQ": "103.NQ00Y", "ES": "103.ES00Y", "YM": "103.YM00Y", "CL": "102.CL00Y", "GC": "101.GC00Y", "SI": "101.SI00Y"}
            em = self.em_quotes.get(em_map.get(fut_code, ""))
            if em and em.get("prev") and em["prev"] > 0:
                info = {
                    "last": em["last"],
                    "prev_settle": em["prev"],
                    "chg_pct": (em["last"] / em["prev"] - 1.0) * 100.0,
                    "date": self.cn_trade_date or datetime.now(CST).strftime("%Y-%m-%d"),
                    "time": "",
                }
        if not info:
            return 0.0, f"{fut_code} 暂无期货数据"

        f_date = info["date"]
        if (etf_last_date and f_date <= etf_last_date) or (nav_date and f_date <= nav_date):
            return 0.0, f"{fut_code} 已包含于最新收盘 ({f_date})"

        return info["chg_pct"] / 100.0, f"{fut_code} 亚盘 {info['chg_pct']:+.2f}% ({f_date} {info.get('time', '')})".strip()


def _evaluate_fund(engine: DashboardMarketEngine, f: dict[str, Any], nav: float, nav_date: str) -> tuple[float, str, dict[str, Any]]:
    """计算单只 LOF 估算净值与详细拆解"""
    legs = f["legs"]
    min_ratio = float(f.get("min_valid_ratio", 0.55))

    def _run_legs(leg_list: list[tuple[str, float, str, str | None, float]]) -> dict[str, Any] | None:
        target_w = sum(w for _, w, _, _, _ in leg_list)
        valid_w = 0.0
        weighted_total = 0.0
        weighted_bench = 0.0
        weighted_fut = 0.0
        weighted_fx = 0.0
        any_updated = False

        bench_notes: list[str] = []
        fut_notes: list[str] = []
        fx_notes: list[str] = []
        fut_codes: list[str] = []

        for spec, w, fx_code, fut_code, fut_beta in leg_list:
            series = engine.get_series(spec)
            b_ret, bd, ld = engine.calc_return_since(series, nav_date)
            if b_ret is None:
                continue

            raw_fut_ret, f_note = engine.get_futures_overlay(fut_code, ld, nav_date) if (fut_code and fut_beta > 0) else (0.0, "")
            eff_fut_ret = raw_fut_ret * fut_beta

            if (ld and (not nav_date or ld > nav_date)) or abs(eff_fut_ret) > 1e-8:
                any_updated = True
                fx_ret, fx_note = engine.calc_fx_return_since(fx_code, nav_date)
                leg_tot = (1.0 + b_ret) * (1.0 + eff_fut_ret) * (1.0 + fx_ret) - 1.0
            else:
                fx_ret, fx_note = 0.0, "已同步至净值日"
                leg_tot = 0.0

            weighted_total += w * leg_tot
            weighted_bench += w * b_ret
            weighted_fut += w * eff_fut_ret
            weighted_fx += w * fx_ret
            valid_w += w

            short_sym = spec.split(":", 1)[-1]
            if len(leg_list) <= 3 or short_sym.startswith("ARK") or short_sym == "QQQ":
                span = f"{bd[5:]}→{ld[5:]}" if (bd and ld and bd != ld) else (ld[5:] if ld else "")
                bench_notes.append(f"{short_sym} {b_ret * 100:+.2f}%" + (f" ({span})" if span else ""))
            if fut_code and fut_code not in fut_codes:
                fut_codes.append(fut_code)
            if f_note and f_note not in fut_notes:
                fut_notes.append(f_note)
            if fx_note and fx_note not in fx_notes:
                fx_notes.append(fx_note)

        if valid_w <= 0 or (valid_w / target_w) < min_ratio:
            return None

        scale = target_w / valid_w
        return {
            "total_ret": weighted_total * scale,
            "bench_ret_avg": (weighted_bench / valid_w),
            "fut_ret_avg": (weighted_fut / valid_w),
            "fx_ret_avg": (weighted_fx / valid_w),
            "pos": target_w,
            "any_updated": any_updated,
            "bench_note": " / ".join(bench_notes) if bench_notes else f["bench_name"],
            "fut_code": "+".join(fut_codes) if fut_codes else "无",
            "fut_note": " / ".join(fut_notes) if fut_notes else "无期货叠加",
            "fx_note": " / ".join(fx_notes) if fx_notes else "人民币计价，无汇率项",
            "valid_ratio": valid_w / target_w,
        }

    res = _run_legs(legs)
    used_fallback = False
    if res is None and f.get("fallback_legs"):
        res = _run_legs(f["fallback_legs"])
        used_fallback = True

    if res is None:
        return nav, "最新官方净值（暂无实时行情）", {
            "base_nav": nav,
            "nav_date": nav_date,
            "intraday_est_pct": 0.0,
            "note": "实时标的暂不可用，暂按最新官方净值",
        }

    est_nav = nav * (1.0 + res["total_ret"]) if res["any_updated"] else nav

    if f["type"] in ("a_share", "cn_commodity"):
        method = "上期所结算价基准实时估值" if f["type"] == "cn_commodity" else "跟踪指数盘中实时估值"
        if not res["any_updated"]:
            method = "官方净值已更新至今日"
        breakdown = {
            "base_nav": nav,
            "nav_date": nav_date,
            "position": round(res["pos"], 2),
            "intraday_est_pct": round(res["total_ret"] * 100.0, 2),
            "note": f"{f['bench_name']}：{res['bench_note']}（仓位系数 {res['pos']*100:.0f}%）",
        }
        return est_nav, method, breakdown

    method = "多日标的连乘 + 盘中期货 + 汇率" if res["fut_code"] != "无" else "多日标的连乘 + 汇率对齐"
    if all(leg[2] == "NONE" for leg in legs) and not used_fallback:
        method = "中证人民币指数多日对齐"
    if not res["any_updated"]:
        method = "官方净值已包含最新收盘"

    breakdown = {
        "base_nav": nav,
        "nav_date": nav_date,
        "position": round(res["pos"], 2),
        "benchmark": f["bench_name"] + (" [兜底]" if used_fallback else ""),
        "benchmark_ret_pct": round(res["bench_ret_avg"] * 100.0, 2),
        "benchmark_note": res["bench_note"],
        "futures": res["fut_code"],
        "futures_ret_pct": round(res["fut_ret_avg"] * 100.0, 2),
        "futures_note": res["fut_note"],
        "fx_ret_pct": round(res["fx_ret_avg"] * 100.0, 2),
        "fx_note": res["fx_note"],
    }
    return est_nav, method, breakdown


def compute_all_lof_data(force_refresh: bool = False) -> dict[str, Any]:
    now_ts = time.time()
    if not force_refresh and _CACHE["data"] is not None and (now_ts - _CACHE["ts"] < CACHE_TTL):
        cached = dict(_CACHE["data"])
        cached["cached"] = True
        return cached

    codes = [f["code"] for f in FUNDS]

    # 收集所有需要的美股 ETF、中证指数和港股指数历史
    us_tickers: set[str] = set()
    csi_codes: set[str] = set()
    hk_codes: set[str] = set()
    for f in FUNDS:
        for grp in (f.get("legs") or [], f.get("fallback_legs") or []):
            for spec, _, _, _, _ in grp:
                if spec.startswith("us:"):
                    us_tickers.add(spec[3:].upper())
                elif spec.startswith("csi:"):
                    csi_codes.add(spec[4:])
                elif spec.startswith("hk:"):
                    hk_codes.add(spec[3:])

    engine = DashboardMarketEngine()
    quotes: dict[str, dict[str, Any]] = {}
    em_navs: dict[str, dict[str, Any]] = {}
    purchase_info: dict[str, dict[str, Any]] = {}

    with ThreadPoolExecutor(max_workers=20) as pool:
        f_quotes = pool.submit(fetch_tencent_quotes, codes)
        f_em_navs = pool.submit(fetch_eastmoney_fund_info, codes)
        f_engine = pool.submit(engine.load_all, sorted(us_tickers), sorted(csi_codes), sorted(hk_codes))
        f_pur = {pool.submit(fetch_eastmoney_purchase_status, c): c for c in codes}

        quotes = f_quotes.result()
        em_navs = f_em_navs.result()
        f_engine.result()
        for fut in as_completed(f_pur):
            purchase_info[f_pur[fut]] = fut.result()

    items: list[dict[str, Any]] = []
    for f in FUNDS:
        code = f["code"]
        q = quotes.get(code) or {}
        em = em_navs.get(code) or {}
        pur = purchase_info.get(code) or {}

        price = q.get("price")
        nav = em.get("nav") or pur.get("nav_fallback")
        nav_date = em.get("nav_date") or pur.get("nav_date_fallback") or ""

        est_nav: float | None = None
        est_method = ""
        breakdown: dict[str, Any] = {}

        if nav and nav > 0:
            est_nav, est_method, breakdown = _evaluate_fund(engine, f, nav, nav_date)

        premium_pct: float | None = None
        if price and est_nav and est_nav > 0:
            premium_pct = ((price - est_nav) / est_nav) * 100.0

        is_paused = bool(pur.get("is_paused", False))
        items.append({
            "code": code,
            "name": f["name"],
            "full_name": f["full_name"],
            "category": f["category"],
            "type": f["type"],
            "is_sz": code.startswith("16"),
            "bench_name": f["bench_name"],
            "price": round(price, 4) if price is not None else None,
            "change_pct": round(q["change_pct"], 2) if q.get("change_pct") is not None else None,
            "turnover_wan": round(q["turnover_wan"], 1) if q.get("turnover_wan") is not None else None,
            "nav": round(nav, 4) if nav is not None else None,
            "nav_date": nav_date,
            "est_nav": round(est_nav, 4) if est_nav is not None else None,
            "premium_pct": round(premium_pct, 2) if premium_pct is not None else None,
            "est_method": est_method,
            "purchase_status": pur.get("purchase_status", "未知"),
            "purchase_limit": pur.get("purchase_limit", "未知"),
            "is_paused": is_paused,
            "breakdown": breakdown,
        })

    items.sort(key=lambda x: (x["premium_pct"] is not None, x["premium_pct"] if x["premium_pct"] is not None else -9999), reverse=True)

    def _macro_fut(code: str, em_secid: str, label: str, disp: str) -> dict[str, Any]:
        sf = engine.sina_futures.get(code)
        if sf:
            return {"symbol": disp, "label": label, "price": round(sf["last"], 2), "change_pct": round(sf["chg_pct"], 2), "date": sf["date"]}
        em = engine.em_quotes.get(em_secid) or {}
        return {
            "symbol": disp,
            "label": label,
            "price": round(em["last"], 2) if em.get("last") is not None else None,
            "change_pct": round(em["chg_pct"], 2) if em.get("chg_pct") is not None else None,
            "date": engine.cn_trade_date,
        }

    def _macro_fx() -> dict[str, Any]:
        sf = engine.sina_fx_live.get("USDCNH")
        if sf and sf.get("last") and sf.get("prev"):
            chg = (sf["last"] / sf["prev"] - 1.0) * 100.0
            return {"symbol": "USD/CNH", "label": "离岸人民币", "price": round(sf["last"], 4), "change_pct": round(chg, 2), "date": sf["date"]}
        em = engine.em_quotes.get("133.USDCNH") or {}
        return {
            "symbol": "USD/CNH",
            "label": "离岸人民币",
            "price": round(em["last"], 4) if em.get("last") is not None else None,
            "change_pct": round(em["chg_pct"], 2) if em.get("chg_pct") is not None else None,
            "date": engine.cn_trade_date,
        }

    macro = [
        _macro_fut("NQ", "103.NQ00Y", "纳指100期货", "NQ"),
        _macro_fut("ES", "103.ES00Y", "标普500期货", "ES"),
        _macro_fut("CL", "102.CL00Y", "WTI原油期货", "CL"),
        _macro_fut("GC", "101.GC00Y", "COMEX黄金", "GC"),
        _macro_fut("SI", "101.SI00Y", "COMEX白银", "SI"),
        _macro_fx(),
    ]

    valid_premiums = [x["premium_pct"] for x in items if x["premium_pct"] is not None]
    high_premium_cnt = sum(1 for p in valid_premiums if p >= 3.0)
    open_arb_cnt = sum(
        1 for x in items
        if x["premium_pct"] is not None and x["premium_pct"] >= 2.0 and not x["is_paused"]
    )

    payload = {
        "updated_at": datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S"),
        "cached": False,
        "count": len(items),
        "summary": {
            "total": len(items),
            "high_premium_count": high_premium_cnt,
            "open_arb_count": open_arb_cnt,
            "max_premium": max(valid_premiums) if valid_premiums else None,
        },
        "macro": macro,
        "items": items,
    }

    _CACHE["ts"] = now_ts
    _CACHE["data"] = payload
    return payload


class handler(BaseHTTPRequestHandler):
    """Vercel Python Serverless Function 入口"""

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        force = qs.get("refresh", ["0"])[0] in ("1", "true", "yes")

        try:
            data = compute_all_lof_data(force_refresh=force)
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Cache-Control", "s-maxage=30, stale-while-revalidate=60")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(body)
        except Exception as e:
            err = json.dumps({"error": str(e)}, ensure_ascii=False).encode("utf-8")
            self.send_response(500)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(err)
