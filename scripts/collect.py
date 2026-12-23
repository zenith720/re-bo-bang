#!/usr/bin/env python3
"""热播榜数据采集：各平台真热度榜（每类拉满，封顶 200 条，源头不足以实测为准）+ 大搜索索引。

排序铁律：
- 榜单保留平台返回顺序原样输出，绝不按播放量/评分/TMDB popularity 二次重排。
- B站用 pgc/web/rank/list（近 3 天热度，带 rank 名次，校验 rank 升序）。
- 芒果用片库 sort=c2（最热；c1 是最新）。
- 腾讯/爱奇艺/优酷用频道/片库默认顺序（平台热度序，无热度数值可校验）。

产出（相对仓库根目录）：
- data/platform-rank.json  各平台每类热度榜，封顶 200 条
- data/search-index.json   搜索索引：各平台片库索引合并去重，标明播出平台

可选环境变量：
- TMDB_API_KEY  有则给榜单条目匹配 TMDB（海报/评分/简介）；没有也能跑，用平台海报。
- RANK_CAP      榜单每类条数上限，默认 200
- INDEX_PER_CAT 搜索索引每平台每类目标条数，默认 500（B站 800）
- INDEX_MIN_YEAR 搜索索引只保留该年份及以后首播/上映的作品，默认 2020；
  年份缺失且从标题/集数文案也判断不了的条目剔除（宁缺毋滥，不混老片）。
  热度榜与神作专区不受此过滤影响。
- ONLY          只跑指定平台，逗号分隔：qq,iq,yk,mgtv,bili
"""
import hashlib
import threading
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from difflib import SequenceMatcher
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import Request, urlopen

BEIJING = timezone(timedelta(hours=8))
ROOT = Path(__file__).resolve().parent.parent
RANK_CAP = int(os.environ.get("RANK_CAP", "200"))
INDEX_PER_CAT = int(os.environ.get("INDEX_PER_CAT", "500"))
INDEX_MIN_YEAR = int(os.environ.get("INDEX_MIN_YEAR", "2020"))
TMDB_KEY = os.environ.get("TMDB_API_KEY", "").strip()
ONLY = {s.strip() for s in os.environ.get("ONLY", "").split(",") if s.strip()}
SKIP_INDEX = os.environ.get("SKIP_INDEX", "") == "1"

UA_PC = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
         "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
UA_MAC = ("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
          "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36")
UA_IQ = ("Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
         "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Mobile/15E148 Safari/604.1")

KIND_LABEL = {"tv": "剧集", "movie": "电影", "show": "综艺", "anime": "动漫",
              "doc": "纪录片", "fanju": "动漫"}
MEDIA_TYPE = {"tv": "tv", "movie": "movie", "show": "tv", "anime": "tv",
              "doc": "tv", "fanju": "tv"}


def http_json(url, headers=None, data=None, timeout=45, retries=2):
    # 优先 requests：urllib 读腾讯接口大响应会被截断（IncompleteRead）
    try:
        import requests
    except ImportError:
        requests = None
    last = None
    for attempt in range(retries + 1):
        try:
            if requests is not None:
                resp = requests.request("POST" if data else "GET", url, data=data,
                                        headers=headers or {"User-Agent": UA_PC},
                                        timeout=timeout)
                resp.raise_for_status()
                return resp.json(), resp.headers
            req = Request(url, data=data, headers=headers or {"User-Agent": UA_PC},
                          method="POST" if data else "GET")
            with urlopen(req, timeout=timeout) as resp:
                return json.load(resp), resp.headers
        except Exception as err:  # noqa: BLE001
            last = err
            if attempt < retries:
                time.sleep(2 * (attempt + 1))
    raise last


def clean_title(value):
    return str(value or "").replace("·更新", "").strip()


def clean_year(*values):
    for value in values:
        text = str(value or "")
        if len(text) >= 4 and text[:4].isdigit() and 1900 < int(text[:4]) < 2100:
            return text[:4]
    return ""


def https_url(url):
    url = str(url or "").strip()
    if url.startswith("//"):
        return "https:" + url
    if url.startswith("http://"):
        return "https://" + url[7:]
    return url


def make_item(source, cid, title, kind, poster="", backdrop="", teaser="",
              year="", genre="", area="", episode="", rating=None, desc=""):
    title = clean_title(title)
    if not title:
        return None
    return {
        "source": source, "cid": str(cid or (source + title)), "title": title,
        "displayTitle": title, "teaser": str(teaser or "").strip(),
        "year": year, "genre": str(genre or "").strip(), "area": str(area or "").strip(),
        "episodeText": str(episode or "").strip(), "tags": [],
        "mediaType": MEDIA_TYPE[kind], "posterPath": https_url(poster),
        "backdropPath": https_url(backdrop),
        "releaseDate": (year + "-01-01") if year else "",
        "lastUpdateDate": "", "rating": rating, "description": str(desc or "").strip(),
        "kind": KIND_LABEL[kind],
    }


def dedupe_keep_order(items):
    seen, out = set(), []
    for it in items:
        if not it:
            continue
        key = (it["cid"], it["title"])
        if key in seen:
            continue
        seen.add(key)
        out.append(it)
    return out


def infer_year(*texts):
    """年份字段缺失时从标题/集数文案里推断（如「2025中秋奇妙游」「更新至2025…期」）。"""
    for text in texts:
        m = re.search(r"(?:19|20)\d\d", str(text or ""))
        if m:
            return m.group(0)
    return ""


def index_year_ok(year, *texts):
    """搜索索引年份门槛：>= INDEX_MIN_YEAR 才保留；判断不了年份的剔除。"""
    y = clean_year(year) or infer_year(*texts)
    return y if y and int(y) >= INDEX_MIN_YEAR else ""


# ---------------------------------------------------------------- 腾讯视频
QQ_API = ("https://pbaccess.video.qq.com/trpc.multi_vector_layout.mvl_controller"
          ".MVLPageHTTPService/getMVLPage?&vversion_platform=18")
QQ_HEADERS = {"Content-Type": "application/json", "Origin": "https://v.qq.com",
              "Referer": "https://v.qq.com/tv-series-list/v-index.html",
              "Accept-Encoding": "identity",  # 防响应被截断 IncompleteRead
              "User-Agent": UA_MAC}
QQ_CHANNELS = {"tv": "100113", "movie": "100173", "show": "100109", "anime": "100119"}


def qq_page(channel_id, ctx):
    payload = {
        "page_params": {"page_type": "operation", "page_id": "channel_list",
                        "channel_id": channel_id, "filter_params": ""},
        "page_bypass_params": {"params": {"platform_id": "2", "caller_id": "3000010",
                                          "data_mode": "default", "user_mode": "default",
                                          "specified_strategy": ""},
                               "scene": "operation"},
        "page_context": ctx or {},
    }
    body, _ = http_json(QQ_API, QQ_HEADERS,
                        data=json.dumps(payload).encode("utf-8"), timeout=60)
    data = body.get("data") or {}
    items = []
    for mod in (data.get("modules") or {}).values():
        for card in mod.get("cards") or []:
            poster = (card.get("children_list") or {}).get("poster_card")
            if poster:
                raw = poster.get("cards") or poster
                if isinstance(raw, list) and raw:
                    items = [i.get("params") or {} for i in raw]
                    break
        if items:
            break
    return items, data.get("page_context"), bool(data.get("has_next_page"))


def parse_qq(p, kind):
    teaser = str(p.get("second_title") or p.get("actor_info_core_details") or "").strip()
    return make_item("qq", p.get("cid"), p.get("title"), kind,
                     poster=p.get("new_pic_vt"), backdrop=p.get("new_pic_hz"),
                     teaser=teaser, year=clean_year(p.get("year"), p.get("publish_date")),
                     genre=p.get("main_genre"), area=p.get("area_name"),
                     episode=p.get("timelong"))


def collect_qq(kind, target, index=False):
    ctx, out, pages = None, [], 0
    while len(out) < target and pages < 80:
        raw, ctx, has_next = qq_page(QQ_CHANNELS[kind], ctx)
        pages += 1
        if not raw:
            break
        items = [parse_qq(p, kind) for p in raw]
        if index:
            items = [it for it in items if it and index_year_ok(
                it["year"], it["title"], it["episodeText"])]
        out.extend(items)
        out = dedupe_keep_order(out)
        if not has_next:
            break
    return out[:target]


# ---------------------------------------------------------------- 爱奇艺
IQ_API = "https://pub.m.iqiyi.com/h5/main/recVideos/lib/"
IQ_CHANNELS = {"tv": 2, "movie": 1, "show": 6, "anime": 4}


def parse_iq(v, kind):
    kvs = v.get("kvs") or {}
    teaser = str(v.get("desc") or kvs.get("featureSubTitle") or "").strip()
    aid = str(v.get("albumId") or v.get("qipuId") or "").strip()
    poster = v.get("albumImageUrl") or v.get("qualityImageUrl") or v.get("imageUrl") or ""
    return make_item("iq", "iq" + aid, v.get("albumName") or v.get("shortTitle"), kind,
                     poster=poster, backdrop=v.get("imageUrl"), teaser=teaser,
                     year=clean_year(v.get("year"), v.get("period")),
                     episode=v.get("lowerRightCorner"))


def collect_iq(kind, target, index=False):
    out, page = [], 1
    while len(out) < target and page <= 60:
        query = {"page_id": page, "mode": 11, "channel_id": IQ_CHANNELS[kind],
                 "ret_num": 100, "pos": 1, "type": "list", "post": "list",
                 "from": "mobile_videolib", "is_unified_interface": 1,
                 "version": "1.0.0", "play_platform": "H5_QIYI"}
        body, _ = http_json(IQ_API + "?" + urlencode(query),
                            {"User-Agent": UA_IQ, "Referer": "https://m.iqiyi.com/",
                             "Accept": "application/json"})
        videos = ((body.get("data") or {}).get("videos") or [])
        if not videos:
            break
        items = [parse_iq(v, kind) for v in videos]
        if index:
            items = [it for it in items if it and index_year_ok(
                it["year"], it["title"], it["episodeText"])]
        out.extend(items)
        out = dedupe_keep_order(out)
        page += 1
    return out[:target]


# ---------------------------------------------------------------- 优酷
YK_APP = "24679788"
YK_API = "mtop.youku.columbus.home.query"
YK_SYS = json.dumps({
    "device": "pcweb", "os": "pcweb", "ver": "1.0.0.0", "userAgent": UA_PC,
    "guid": "1590141704165YXe", "appPackageKey": "com.youku.pcweb", "young": 0,
    "brand": "", "network": "", "ouid": "", "idfa": "", "scale": "", "operator": "",
    "resolution": "", "pid": "36370125020498", "appkey": YK_APP, "childGender": 0,
    "disableUserRec": "0"}, separators=(",", ":"))
YK_CATEGORY = {"tv": "电视剧", "movie": "电影", "show": "综艺", "anime": "动漫"}
_yk_token = {"tk": "", "ck": ""}
_yk_lock = threading.Lock()


def yk_raw(data):
    ts = str(int(time.time() * 1000))
    sign = hashlib.md5((_yk_token["tk"] + "&" + ts + "&" + YK_APP + "&" + data).encode()).hexdigest()
    query = urlencode({"jsv": "2.6.1", "appKey": YK_APP, "t": ts, "sign": sign,
                       "api": YK_API, "v": "1.0", "dataType": "json",
                       "type": "originaljson", "data": data})
    req = Request(f"https://acs.youku.com/h5/{YK_API}/1.0/?{query}",
                  headers={"User-Agent": UA_PC, "Referer": "https://www.youku.com/ku/webtv",
                           "Cookie": _yk_token["ck"]})
    with urlopen(req, timeout=45) as resp:
        set_cookie = "; ".join(resp.headers.get_all("Set-Cookie") or [])
        body = json.load(resp)
    match = re.search(r"_m_h5_tk=([^;,]+)", set_cookie)
    if match:
        _yk_token["tk"] = match.group(1).split("_")[0]
        enc = re.search(r"_m_h5_tk_enc=([^;,]+)", set_cookie)
        _yk_token["ck"] = f"_m_h5_tk={match.group(1)}; _m_h5_tk_enc={enc.group(1) if enc else ''}"
    return body


def yk_call(data):
    with _yk_lock:
        return _yk_call_locked(data)


def _yk_call_locked(data):
    if not _yk_token["tk"]:
        try:
            yk_raw(data)
        except Exception:  # noqa: BLE001
            pass
    body = yk_raw(data)
    ret = (body or {}).get("ret") or []
    if ret and "TOKEN" in str(ret[0]):
        body = yk_raw(data)
    return body


def yk_nodes(node, out):
    if isinstance(node, list):
        for item in node:
            yk_nodes(item, out)
        return
    if not isinstance(node, dict):
        return
    data = node.get("data")
    if isinstance(data, dict) and data.get("title") and data.get("action") \
            and (data.get("img") or data.get("hImg")):
        out.append(data)
    for key, value in node.items():
        if key in ("action", "trackShow", "report"):
            continue
        yk_nodes(value, out)


def yk_show_id(d):
    return str((d.get("action") or {}).get("value") or "")


# 优酷节点本身不带年份/日期字段（tags 里也没有），但片库筛选有 year 维度
# （filterParam 加 |year:2026，响应筛选项 isChecked 可验证生效）。
# 年份只能靠「条目出现在哪个年份的筛选榜里」反查，按 show id 精确匹配，
# 不靠标题猜、不拿当前年份兜底；查不到就留空。
# 年份筛选榜每类每年只返回一页（pageNo=2 为空，约 8~26 条），
# 不在该年首屏的条目反查不到，属平台返回上限。
_YK_PAGE_CACHE = {}
_YK_CACHE_LOCK = threading.Lock()


def yk_fetch(kind, page=1, year=None):
    """取一页优酷节点；year 给定时带年份筛选。进程内缓存，榜单反查与
    索引逐年抓共用同一页，避免重复请求。"""
    key = (kind, page, year or "")
    with _YK_CACHE_LOCK:
        if key in _YK_PAGE_CACHE:
            return _YK_PAGE_CACHE[key]
    category = YK_CATEGORY[kind]
    filter_param = "type:" + category + "|mainArea:中国内地"
    if year:
        filter_param += "|year:" + str(year)
    inner = {"utdid": "FE1oI9Z/92QCAWeOjJcxfUHN", "gray": "0", "pageNo": page,
             "debug": 0, "bizKey": "kuflix_pc_home",
             "appPackageKey": "com.youku.pcweb", "showNodeList": 1,
             "reqSubNode": 1, "nodeKey": "ALL", "ip": "127.0.0.1",
             "bizContext": json.dumps(
                 {"filterParam": filter_param,
                  "category": category, "optionRefresh": 1}, separators=(",", ":"))}
    payload = json.dumps({"ms_codes": "2019061000",
                          "params": json.dumps(inner, ensure_ascii=False),
                          "system_info": YK_SYS}, ensure_ascii=False)
    body = yk_call(payload)
    nodes = []
    yk_nodes(body, nodes)
    with _YK_CACHE_LOCK:
        _YK_PAGE_CACHE[key] = nodes
    return nodes


def parse_yk(d, kind, year=""):
    tags = [t.get("text", {}).get("title") for t in (d.get("tags") or [])
            if isinstance(t, dict)]
    tags = [t for t in tags if t]
    genre = next((t for t in reversed(tags) if " · " in t), "")
    episode = next((t for t in tags if t.startswith("更新至") or t.endswith("集全")
                    or t.endswith("期全")), "")
    return make_item("yk", "yk" + str(d.get("title")), d.get("title"), kind,
                     poster=d.get("img") or d.get("hImg"), backdrop=d.get("hImg"),
                     teaser=genre, year=clean_year(year, *tags),
                     genre=genre.replace(" · ", " / ") if genre else "",
                     area="中国内地", episode=episode)


def yk_fill_years(kind, pairs):
    """给缺年份的榜单条目反查年份：pairs 为 (item, show_id) 列表，原地填
    year/releaseDate，不改顺序。年份从当年往下扫到 2015（筛选里更早是
    2011-2014 / 更早的区间桶，给不出确切年份，不扫）；全部命中即停，
    单年请求失败跳过该年，失败不拖垮整榜。"""
    missing = {sid: it for it, sid in pairs if it and sid and not it["year"]}
    if not missing:
        return
    failures = 0
    for year in range(datetime.now(BEIJING).year, 2014, -1):
        if not missing or failures >= 3:
            break
        try:
            nodes = yk_fetch(kind, 1, year)
            failures = 0
        except Exception:  # noqa: BLE001
            failures += 1
            continue
        for d in nodes:
            it = missing.pop(yk_show_id(d), None)
            if it is not None:
                it["year"] = str(year)
                it["releaseDate"] = str(year) + "-01-01"


def collect_yk(kind, target, index=False):
    if index:
        # 索引只收 INDEX_MIN_YEAR 及以后：按年份筛选逐年抓并标注年份
        # （同 B站口径），每类每年平台只给一页，条数到不了 target 属正常。
        years = list(range(datetime.now(BEIJING).year, INDEX_MIN_YEAR - 1, -1))
        per_year = max(30, -(-target // len(years)))
        out, failures = [], 0
        for year in years:
            if failures >= 3:
                break
            try:
                nodes = yk_fetch(kind, 1, year)
                failures = 0
            except Exception:  # noqa: BLE001
                failures += 1
                continue
            out.extend(parse_yk(d, kind, str(year)) for d in nodes[:per_year])
        return dedupe_keep_order(out)[:target]
    pairs, seen = [], set()
    def take(nodes, year=""):
        for d in nodes:
            it = parse_yk(d, kind, year)
            if not it:
                continue
            key = (yk_show_id(d) or it["cid"], it["title"])
            if key in seen:
                continue
            seen.add(key)
            pairs.append((it, yk_show_id(d)))
    # 主榜只有一页（pageNo=2 为空，各类 1~25 条）；不足 target 时按年份
    # 筛选榜从当年往下逐年补位（同平台同类、平台顺序原样），补满为止。
    # 电影类平台本身给得极少，逐年扫完仍不足属平台上限。
    take(yk_fetch(kind, 1))
    failures = 0
    for year in range(datetime.now(BEIJING).year, 2014, -1):
        if len(pairs) >= target or failures >= 3:
            break
        try:
            take(yk_fetch(kind, 1, year), str(year))
            failures = 0
        except Exception:  # noqa: BLE001
            failures += 1
    pairs = pairs[:target]
    yk_fill_years(kind, pairs)
    return [it for it, _sid in pairs]


# ---------------------------------------------------------------- 芒果TV
MG_API = "https://pianku.api.mgtv.com/rider/list/pcweb/v3"
MG_CHANNELS = {"tv": 2, "movie": 3, "show": 1, "anime": 50, "doc": 51}


def parse_mg(d, kind):
    score = None
    try:
        score = float(d.get("zhihuScore") or 0) or None
    except (TypeError, ValueError):
        score = None
    kinds = d.get("kind") or []
    return make_item("mgtv", "mg" + str(d.get("clipId") or d.get("title")),
                     d.get("title"), kind,
                     poster=d.get("imgV") or d.get("img"), backdrop=d.get("imgUrlH") or d.get("img"),
                     teaser=d.get("subtitle"), year=clean_year(d.get("year")),
                     genre=" / ".join(kinds[:4]), episode=d.get("updateInfo"),
                     rating=score, desc=d.get("story"))


def collect_mg(kind, target, index=False):
    out, page = [], 1
    while len(out) < target and page <= 40:
        # sort=c2 为「最热」，c1 为「最新」——榜单与索引都用 c2
        query = {"allowedpn": 1, "platform": "pcweb", "channelId": MG_CHANNELS[kind],
                 "pn": page, "pc": 50, "kind": "a1", "area": "a1",
                 "year": "all", "sort": "c2"}
        body, _ = http_json(MG_API + "?" + urlencode(query),
                            {"User-Agent": UA_PC, "Referer": "https://www.mgtv.com/"})
        docs = ((body.get("data") or {}).get("hitDocs") or [])
        if not docs:
            break
        items = [parse_mg(d, kind) for d in docs]
        if index:
            items = [it for it in items if it and index_year_ok(
                it["year"], it["title"], it["episodeText"])]
        out.extend(items)
        out = dedupe_keep_order(out)
        page += 1
    return out[:target]


# ---------------------------------------------------------------- B站
BILI_HEADERS = {"User-Agent": UA_PC, "Referer": "https://www.bilibili.com/"}
BILI_RANK_TYPES = {"tv": 5, "movie": 2, "show": 7, "doc": 3, "anime": 4, "fanju": 1}
BILI_INDEX_TYPES = {"tv": 5, "movie": 2, "show": 7, "doc": 3, "anime": 4, "fanju": 1}


def bili_get(path, params):
    body, _ = http_json("https://api.bilibili.com" + path + "?" + urlencode(params),
                        BILI_HEADERS)
    if body.get("code") != 0:
        raise RuntimeError(f"bilibili {path}: {body.get('code')} {body.get('message')}")
    return body.get("result") or body.get("data") or {}


def parse_bili_rank(item, kind):
    rating = None
    m = re.match(r"([\d.]+)分", str(item.get("rating") or ""))
    if m:
        rating = float(m.group(1))
    episode = str((item.get("new_ep") or {}).get("index_show") or "")
    return make_item("bili", "bili" + str(item.get("season_id")), item.get("title"),
                     kind, poster=item.get("cover"),
                     backdrop=item.get("ss_horizontal_cover"),
                     year=clean_year(episode), episode=episode, rating=rating)


_BILI_DETAIL_CACHE = {}
_BILI_DETAIL_LOCK = threading.Lock()


def bili_season_detail(season_id):
    """榜单接口不带年份/题材：到 season 详情取 publish.pub_time（上线日期）
    与 styles（题材标签，如 剧情/恐怖/搞笑）一并补。失败返回空，不拖垮整榜。"""
    sid = str(season_id or "")
    if not sid:
        return "", ""
    with _BILI_DETAIL_LOCK:
        if sid in _BILI_DETAIL_CACHE:
            return _BILI_DETAIL_CACHE[sid]
    date, genre = "", ""
    try:
        result = bili_get("/pgc/view/web/season", {"season_id": sid})
        publish = result.get("publish") or {}
        if not publish.get("unknow_pub_date"):
            m = re.match(r"(\d{4}-\d{2}-\d{2})", str(publish.get("pub_time") or ""))
            if m and clean_year(m.group(1)):
                date = m.group(1)
        styles = [str(x).strip() for x in (result.get("styles") or []) if str(x).strip()]
        genre = " / ".join(styles[:6])
    except Exception:  # noqa: BLE001
        date, genre = "", ""
    with _BILI_DETAIL_LOCK:
        _BILI_DETAIL_CACHE[sid] = (date, genre)
    return date, genre


def bili_pub_date(season_id):
    return bili_season_detail(season_id)[0]


def collect_bili_rank(kind, target):
    rows = bili_get("/pgc/web/rank/list",
                    {"day": 3, "season_type": BILI_RANK_TYPES[kind]}).get("list") or []
    if rows:
        ranks = [r.get("rank") for r in rows if isinstance(r.get("rank"), int)]
        if ranks != sorted(ranks):
            raise RuntimeError(f"bilibili {kind} rank 字段非升序，拒绝输出以免乱序")
    items = dedupe_keep_order([parse_bili_rank(r, kind) for r in rows])
    if len(items) < target:
        # 热度榜本身只有 0~99 条（综艺长期为空）：其后用片库索引 order=2
        # （播放数）同类条目按平台顺序续排去重，拉满到 target。
        seen = {(it["cid"], it["title"]) for it in items}
        page = 1
        while len(items) < target and page <= 20:
            data = bili_get("/pgc/season/index/result", {
                "season_type": BILI_INDEX_TYPES[kind], "page": page,
                "pagesize": 50, "area": -1, "is_finish": -1,
                "type": 1, "sort": 0, "order": 2})
            batch = data.get("list") or []
            if not batch:
                break
            for r in batch:
                it = parse_bili_index(r, kind)
                if it and (it["cid"], it["title"]) not in seen:
                    seen.add((it["cid"], it["title"]))
                    items.append(it)
            page += 1
    items = items[:target]
    # 给缺年份/缺题材的条目补详情（电影已有上映年份的不动，避免上线年≠上映年）
    missing = [it for it in items if it and (not it["year"] or not it["genre"])]
    if missing:
        with ThreadPoolExecutor(max_workers=24) as pool:
            details = pool.map(lambda it: bili_season_detail(it["cid"][4:]), missing)
            for it, (date, genre) in zip(missing, details):
                if date and not it["year"]:
                    it["year"] = date[:4]
                    it["releaseDate"] = date
                if genre and not it["genre"]:
                    it["genre"] = genre
    return items


# B站片库按风格（题材）筛选：给题材榜供数。style_id 来自 index/condition
# 接口实测（电影含恐怖/惊悚，电视剧含搞笑/悬疑等，动漫含搞笑/恋爱等）。
BILI_GENRE_STYLES = {
    "movie": [(10050, "剧情"), (10051, "喜剧"), (10052, "爱情"), (10053, "动作"),
              (10054, "恐怖"), (10023, "科幻"), (10055, "犯罪"), (10056, "惊悚"),
              (10057, "悬疑"), (10018, "奇幻"), (10058, "战争"), (10059, "动画")],
    "tv": [(10050, "剧情"), (10021, "搞笑"), (10057, "悬疑"), (10081, "古装"),
           (10018, "奇幻"), (10058, "战争"), (10023, "科幻"), (10084, "情感")],
    "anime": [(10021, "搞笑"), (10018, "奇幻"), (10023, "科幻"), (10057, "悬疑"),
              (10029, "恋爱"), (10041, "推理")],
    "fanju": [(10021, "搞笑"), (10018, "奇幻"), (10023, "科幻"), (10057, "悬疑"),
              (10029, "恋爱"), (10041, "推理")],
}


# 风格名与详情 styles 词表不完全一致时的等价词（校验用）
BILI_STYLE_SYNONYMS = {"搞笑": {"搞笑", "喜剧"}, "恋爱": {"恋爱", "爱情"},
                       "推理": {"推理", "悬疑"}, "情感": {"情感", "爱情", "言情"}}


def collect_bili_genre(kind, style_id, style_name, target=200):
    """按风格拉 B站片库（order=2 播放序）给题材榜供数。

    题材不直接写风格名充数：逐条取详情 styles 校验，详情题材里没有
    该风格（或等价词）的剔除，genre 写详情原题材。风格筛选偶有串入
    （同一部片霸多个风格榜首），不校验会把非该题材的片顶进题材榜。"""
    out, page = [], 1
    while len(out) < target and page <= 4:
        data = bili_get("/pgc/season/index/result", {
            "season_type": BILI_INDEX_TYPES[kind], "page": page, "pagesize": 50,
            "area": -1, "is_finish": -1, "type": 1, "sort": 0, "order": 2,
            "style_id": style_id})
        rows = data.get("list") or []
        if not rows:
            break
        for r in rows:
            it = parse_bili_index(r, kind)
            if it:
                out.append(it)
        out = dedupe_keep_order(out)
        page += 1
    out = out[:target]
    accept = BILI_STYLE_SYNONYMS.get(style_name, {style_name})
    with ThreadPoolExecutor(max_workers=24) as pool:
        details = list(pool.map(lambda it: bili_season_detail(it["cid"][4:]), out))
    kept = []
    for it, (date, genre) in zip(out, details):
        if date and not it["year"]:
            it["year"] = date[:4]
            it["releaseDate"] = date
        if genre:
            tokens = {t.strip() for t in genre.split("/")}
            if not (tokens & accept):
                continue  # 详情题材不含该风格：风格筛选串入，剔除
            it["genre"] = genre
        else:
            # 详情拉不到：保留但只标风格名，前端按单源证据处理
            it["genre"] = style_name
        kept.append(it)
    return kept


def parse_bili_index(item, kind, year=""):
    try:
        rating = float(item.get("score")) or None
    except (TypeError, ValueError):
        rating = None
    return make_item("bili", "bili" + str(item.get("season_id")), item.get("title"),
                     kind, poster=item.get("cover"), teaser=item.get("subTitle"),
                     year=year or clean_year(item.get("index_show")),
                     episode=item.get("index_show"), rating=rating)


# B站片库条目本身不带年份字段，只能靠年份筛选逐年抓并标注年份：
# 电视剧/电影/纪录片用 release_date 区间，国创/番剧用 year 区间；
# 综艺没有年份筛选（condition 接口无年份项），年份判断不了，索引不收。
BILI_YEAR_FIELD = {"tv": "release_date", "movie": "release_date",
                   "doc": "release_date", "anime": "year", "fanju": "year"}


def collect_bili_index(kind, target, index=True):
    field = BILI_YEAR_FIELD.get(kind)
    if not field:
        return []
    # 只查到当年：未来年份筛选值无效时接口会忽略条件返回全量，老片会冒充新片
    years = list(range(datetime.now(BEIJING).year, INDEX_MIN_YEAR - 1, -1))
    per_year = max(30, -(-target // len(years)))  # 每年配额，避免近年占满
    out = []
    for year in years:
        if field == "release_date":
            keyword = f"[{year}-01-01 00:00:00,{year + 1}-01-01 00:00:00)"
        else:
            keyword = f"[{year},{year + 1})"
        got, page = [], 1
        while len(got) < per_year and page <= 30:
            data = bili_get("/pgc/season/index/result", {
                "season_type": BILI_INDEX_TYPES[kind], "page": page, "pagesize": 50,
                "area": -1, "is_finish": -1, "type": 1, "sort": 0,
                "order": 2, field: keyword})  # order=2 播放数（累计），仅作搜索索引
            rows = data.get("list") or []
            if not rows:
                break
            got.extend(parse_bili_index(r, kind, str(year)) for r in rows)
            got = dedupe_keep_order(got)
            page += 1
        out.extend(got[:per_year])
    return dedupe_keep_order(out)[:target]



# ---------------------------------------------------------------- 海外 FlixPatrol
# FlixPatrol 每平台每类只公布全球 Top10。扩容口径：全球榜 1~10 名原样保留，
# 11 名起用同平台在美/台/港/新/韩/日六个国家榜的上榜积分续排
# （积分 = Σ(11-名次)，同分比上榜国家数、再比最佳名次），去重总量全给（封顶 target）。
# 数据源为 MakkaPakka518/List 的 flixpatrol 公开 JSON（每日更新）。
FLIX_BASE = "https://raw.githubusercontent.com/MakkaPakka518/List/main/data/flixpatrol/"
FLIX_COUNTRIES = ["united-states", "taiwan", "hong-kong", "singapore",
                  "south-korea", "japan"]
FLIX_PLATFORMS = {"netflix": "netflix", "hbo": "hbo-max", "disney": "disney",
                  "prime": "amazon-prime", "apple": "apple-tv",
                  "paramount": "paramount-plus"}


def parse_flix(x, kind):
    title = x.get("tmdbTitle") or x.get("title")
    it = make_item("flix", "flix" + str(x.get("tmdbId") or x.get("title")),
                   title, "tv" if kind == "tv" else "movie",
                   poster=x.get("posterPath"), backdrop=x.get("backdropPath"),
                   year=clean_year(x.get("releaseDate")),
                   rating=x.get("rating") or None, desc=x.get("description"))
    if it:
        it["origTitle"] = x.get("title") or ""
        if x.get("tmdbId"):
            it["tmdbId"] = x["tmdbId"]
        if x.get("releaseDate"):
            it["releaseDate"] = x["releaseDate"]
    return it


def collect_flix(target):
    """返回 {list_id: items}，list_id 与前端一致：netflix-tv / netflix-movies 等。"""
    def fetch(name):
        body, _ = http_json(FLIX_BASE + name + ".json",
                            {"User-Agent": UA_PC}, timeout=30)
        return body
    world = fetch("world")
    countries = []
    for name in FLIX_COUNTRIES:
        try:
            countries.append(fetch(name))
        except Exception:  # noqa: BLE001
            continue
    out = {}
    for key, slug in FLIX_PLATFORMS.items():
        for kind in ("tv", "movies"):
            def chart(doc):
                return (((doc.get("platforms") or {}).get(slug) or {})
                        .get("charts") or {}).get(kind) or []
            head = [parse_flix(x, kind) for x in chart(world)]
            head = dedupe_keep_order(head)
            seen = {(it["cid"], it["title"]) for it in head}
            scores = {}
            for doc in countries:
                for x in chart(doc):
                    it = parse_flix(x, kind)
                    if not it or (it["cid"], it["title"]) in seen:
                        continue
                    rank = x.get("rank") if isinstance(x.get("rank"), int) else 10
                    entry = scores.setdefault((it["cid"], it["title"]),
                                              [0, 0, 99, it])
                    entry[0] += max(0, 11 - rank)
                    entry[1] += 1
                    entry[2] = min(entry[2], rank)
            extras = [e[3] for e in sorted(
                scores.values(), key=lambda e: (-e[0], -e[1], e[2]))]
            out[f"{key}-{kind}"] = (head + extras)[:target]
    return out


# ---------------------------------------------------------------- Bangumi 题材供数
def bangumi_tag_ok(subject_id, tag):
    """Bangumi 标签是用户打的，梗标签会把非恐怖番顶进恐怖榜
    （如乐队番被打「恐怖」）。逐条查标签计数：该标签需有足够
    人数且占最高标签一定比例才算数。查不到时不放行（宁缺毋滥）。"""
    try:
        body, _ = http_json(f"https://api.bgm.tv/v0/subjects/{subject_id}",
                            {"User-Agent": "re-bo-bang/1.0 (hotlist genre donor)"},
                            timeout=30, retries=1)
    except Exception:  # noqa: BLE001
        return False
    tags = {t.get("name"): t.get("count") or 0 for t in (body.get("tags") or [])}
    count = tags.get(tag, 0)
    top = max(tags.values(), default=0)
    if tag == "恐怖" and count < tags.get("惊悚", 0):
        # 惊悚标签比恐怖还多的是惊悚/黑暗番，恐怖只是梗标签
        return False
    return count >= 20 and top > 0 and count >= top * 0.03


def collect_bangumi_genre(tag, target=100):
    """Bangumi 按标签拉动画（免密钥），给恐怖等国内平台缺题材的榜供数。
    候选再逐条用标签计数校验，弱/梗标签剔除。"""
    out, offset = [], 0
    while len(out) < target and offset < 200:
        body, _ = http_json(
            f"https://api.bgm.tv/v0/search/subjects?limit=50&offset={offset}",
            {"User-Agent": "re-bo-bang/1.0 (hotlist genre donor)",
             "Content-Type": "application/json"},
            data=json.dumps({"keyword": "", "sort": "heat",
                             "filter": {"type": [2], "tag": [tag]}}).encode(),
            timeout=60, retries=1)
        rows = body.get("data") or []
        if not rows:
            break
        for x in rows:
            title = x.get("name_cn") or x.get("name")
            images = x.get("images") or {}
            score = ((x.get("rating") or {}).get("score")) or None
            eps = x.get("eps") or x.get("total_episodes")
            it = make_item("bangumi", "bgm" + str(x.get("id")), title, "anime",
                           poster=images.get("large") or x.get("image"),
                           year=clean_year(x.get("date")), genre=tag,
                           episode=(f"全{eps}话" if eps else ""),
                           rating=score, desc=(x.get("summary") or "")[:300])
            if it:
                out.append(it)
        out = dedupe_keep_order(out)
        offset += 50
    with ThreadPoolExecutor(max_workers=8) as pool:
        oks = list(pool.map(lambda it: bangumi_tag_ok(it["cid"][3:], tag), out))
    return [it for it, ok in zip(out, oks) if ok][:target]


# ---------------------------------------------------------------- TMDB（可选）
TITLE_NOISE = (r"普通话版?|国语版?|粤语版?|日语版?|中配版?|原声版?|未删减版?|修复版?|重映版?",
               r"第\s*[0-9一二三四五六七八九十百]+\s*[季期部篇]",
               r"(?:年番|完结季|完结篇|特别篇|番外篇|精编版|会员版|完整版|速看版|特辑)")


def search_title(title):
    text = str(title or "").strip()
    for pattern in TITLE_NOISE:
        text = re.sub(pattern, "", text)
    text = re.sub(r"[（(][^)）]*[)）]|\[[^\]]*\]|【[^】]*】", "", text)
    return re.sub(r"\s+", " ", text).strip()


def tmdb_get(path, params):
    headers = {"Accept": "application/json"}
    query = dict(params)
    if TMDB_KEY.startswith("eyJ"):
        headers["Authorization"] = f"Bearer {TMDB_KEY}"
    else:
        query["api_key"] = TMDB_KEY
    body, _ = http_json(f"https://api.themoviedb.org/3/{path}?{urlencode(query)}",
                        headers, timeout=30)
    return body


def tmdb_match(item):
    names = [search_title(item["title"])]
    if not names[0]:
        return None
    media = item["mediaType"]
    for kind in (media, "movie" if media == "tv" else "tv"):
        try:
            data = tmdb_get(f"search/{kind}", {"query": names[0], "language": "zh-CN",
                                               "include_adult": "false"})
        except Exception:  # noqa: BLE001
            continue
        best, best_score = None, 0.0
        for hit in data.get("results") or []:
            titles = [hit.get(k) for k in ("name", "title", "original_name",
                                           "original_title") if hit.get(k)]
            score = max((SequenceMatcher(None, re.sub(r"[^\w]", "", names[0].lower()),
                                         re.sub(r"[^\w]", "", t.lower())).ratio()
                         for t in titles), default=0)
            date = str(hit.get("first_air_date") or hit.get("release_date") or "")
            if item["year"] and date[:4] == item["year"]:
                score += 0.5
            if score > best_score:
                best, best_score = hit, score
        if best and best_score >= 0.72 and (best.get("poster_path") or best.get("backdrop_path")):
            return kind, best
    return None


TMDB_GENRES = {28: "动作", 12: "冒险", 16: "动画", 35: "喜剧", 80: "犯罪",
               99: "纪录片", 18: "剧情", 10751: "家庭", 14: "奇幻", 36: "历史",
               27: "恐怖", 10402: "音乐", 9648: "悬疑", 10749: "爱情",
               878: "科幻", 10770: "电视电影", 53: "惊悚", 10752: "战争",
               37: "西部", 10759: "动作冒险", 10762: "儿童", 10763: "新闻",
               10764: "真人秀", 10765: "科幻奇幻", 10766: "肥皂剧",
               10767: "脱口秀", 10768: "战争政治"}


def enrich_tmdb(items):
    if not TMDB_KEY:
        return items
    # 榜单拉满后条数大增：只给每榜前 60 条匹配 TMDB（海报/评分），
    # 其余用平台海报，避免采集时长爆炸
    head, tail = items[:60], items[60:]
    def work(item):
        try:
            found = tmdb_match(item)
        except Exception:  # noqa: BLE001
            found = None
        if found:
            kind, hit = found
            item["tmdbId"] = hit["id"]
            item["mediaType"] = kind
            if hit.get("poster_path"):
                item["posterPath"] = hit["poster_path"]
            if hit.get("backdrop_path"):
                item["backdropPath"] = hit["backdrop_path"]
            if hit.get("vote_average"):
                item["rating"] = hit["vote_average"]
            date = str(hit.get("first_air_date") or hit.get("release_date") or "")
            if date:
                item["releaseDate"] = date
                item["year"] = item["year"] or date[:4]
            if not item.get("genre"):
                names = [TMDB_GENRES[g] for g in (hit.get("genre_ids") or [])
                         if g in TMDB_GENRES]
                if names:
                    item["genre"] = " / ".join(names[:4])
        return item
    with ThreadPoolExecutor(max_workers=8) as pool:
        return list(pool.map(work, head)) + tail


# ---------------------------------------------------------------- 汇总
PLATFORM_NAME = {"qq": "腾讯视频", "iq": "爱奇艺", "yk": "优酷",
                 "mgtv": "芒果TV", "bili": "B站"}
RANK_JOBS = [
    ("qq", ["tv", "movie", "show", "anime"], collect_qq),
    ("iq", ["tv", "movie", "show", "anime"], collect_iq),
    ("yk", ["tv", "movie", "show", "anime"], collect_yk),
    ("mgtv", ["tv", "movie", "show", "anime", "doc"], collect_mg),
    ("bili", ["tv", "movie", "show", "doc", "anime", "fanju"], None),  # rank 专用
]
INDEX_JOBS = [
    ("qq", ["tv", "movie", "show", "anime"], collect_qq),
    ("iq", ["tv", "movie", "show", "anime"], collect_iq),
    ("yk", ["tv", "movie", "show", "anime"], collect_yk),
    ("mgtv", ["tv", "movie", "show", "anime", "doc"], collect_mg),
    ("bili", ["tv", "movie", "show", "doc", "anime", "fanju"], collect_bili_index),
]


def main():
    lists, counts, errors = {}, {}, []
    index_pool = {}  # (norm title, year) -> entry
    # 与已有数据合并：某平台本次失败时保留上次结果，不把榜单冲空
    try:
        old = json.loads((ROOT / "data" / "platform-rank.json").read_text(encoding="utf-8"))
        lists = old.get("lists") or {}
        counts = {k: len(v) for k, v in lists.items()}
    except Exception:  # noqa: BLE001
        pass
    try:
        old_idx = json.loads((ROOT / "data" / "search-index.json").read_text(encoding="utf-8"))
        for entry in old_idx.get("items") or []:
            # 旧索引也过年份门槛，老片不靠合并续命
            y = index_year_ok(entry.get("y", ""), entry.get("t"), entry.get("e"))
            if not y:
                continue
            entry["y"] = y
            key = (re.sub(r"[^\w]", "", entry["t"].lower()), y)
            index_pool[key] = entry
    except Exception:  # noqa: BLE001
        pass

    def add_index(items, platform):
        for it in items:
            if not it:
                continue
            year = index_year_ok(it["year"], it["title"], it["episodeText"])
            if not year:
                # 本平台没年份：同名同类已有近几年条目则只补播出平台，
                # 否则判断不了新旧，剔除（不混老片）
                norm = re.sub(r"[^\w]", "", it["title"].lower())
                for (t, y), entry in index_pool.items():
                    if t == norm and entry["k"] == it["kind"]:
                        if PLATFORM_NAME[platform] not in entry["pl"]:
                            entry["pl"].append(PLATFORM_NAME[platform])
                        break
                continue
            it = dict(it, year=year)
            key = (re.sub(r"[^\w]", "", it["title"].lower()), year)
            entry = index_pool.get(key)
            if entry is None:
                entry = {"t": it["title"], "p": it["posterPath"], "y": it["year"],
                         "k": it["kind"], "pl": [], "g": it["genre"],
                         "e": it["episodeText"], "r": it["rating"],
                         "d": it["teaser"]}
                index_pool[key] = entry
            if PLATFORM_NAME[platform] not in entry["pl"]:
                entry["pl"].append(PLATFORM_NAME[platform])
            for field, src in (("p", "posterPath"), ("g", "genre"),
                               ("e", "episodeText"), ("d", "teaser")):
                if not entry[field] and it[src]:
                    entry[field] = it[src]
            if entry["r"] is None and it["rating"] is not None:
                entry["r"] = it["rating"]

    rank_jobs = []
    for platform, kinds, collector in RANK_JOBS:
        if ONLY and platform not in ONLY:
            continue
        for kind in kinds:
            rank_jobs.append((platform, kind, collector))

    def run_rank(job):
        platform, kind, collector = job
        if platform == "bili":
            return collect_bili_rank(kind, RANK_CAP)
        return collector(kind, RANK_CAP)

    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = {pool.submit(run_rank, job): job for job in rank_jobs}
        for future in futures:
            platform, kind = futures[future][0], futures[future][1]
            list_id = f"{platform}-{kind}"
            try:
                items = future.result()
            except Exception as err:  # noqa: BLE001
                errors.append(f"{list_id}: {err}")
                print(f"[rank] {list_id} FAILED: {err}", flush=True)
                continue
            items = enrich_tmdb(items)
            # 年份防回退：本次采集某条目没拿到年份（如优酷年份反查在
            # Actions 环境失败）时，按标题从上次榜单补 year/releaseDate，
            # 不把已有年份冲成空导致页面显示「—」
            old_by_title = {x.get("title"): x for x in (lists.get(list_id) or [])
                            if x.get("year") or x.get("releaseDate")}
            for it in items:
                if it.get("year") or it.get("releaseDate"):
                    continue
                prev = old_by_title.get(it.get("title"))
                if prev:
                    it["year"] = prev.get("year") or ""
                    it["releaseDate"] = prev.get("releaseDate") or (
                        it["year"] + "-01-01" if it["year"] else "")
            for i, it in enumerate(items, 1):
                it["rank"] = i
            lists[list_id] = items
            counts[list_id] = len(items)
            add_index(items, platform)
            print(f"[rank] {list_id}: {len(items)}", flush=True)

    if not ONLY or "flix" in ONLY:
        try:
            for list_id, items in collect_flix(RANK_CAP).items():
                items = enrich_tmdb(items)
                for i, it in enumerate(items, 1):
                    it["rank"] = i
                lists[list_id] = items
                counts[list_id] = len(items)
                print(f"[rank] {list_id}: {len(items)}")
        except Exception as err:  # noqa: BLE001
            errors.append(f"flix: {err}")
            print(f"[rank] flix FAILED: {err}")

    index_jobs = []
    for platform, kinds, collector in ([] if SKIP_INDEX else INDEX_JOBS):
        if ONLY and platform not in ONLY:
            continue
        target = 800 if platform == "bili" else INDEX_PER_CAT
        for kind in kinds:
            index_jobs.append((platform, kind, collector, target))

    def run_index(job):
        platform, kind, collector, target = job
        return platform, kind, collector(kind, target, index=True)

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(run_index, job): job for job in index_jobs}
        for future in futures:
            platform, kind = futures[future][0], futures[future][1]
            try:
                _, _, items = future.result()
            except Exception as err:  # noqa: BLE001
                errors.append(f"index {platform}-{kind}: {err}")
                print(f"[index] {platform}-{kind} FAILED: {err}", flush=True)
                continue
            add_index(items, platform)
            print(f"[index] {platform}-{kind}: {len(items)}", flush=True)

    # 题材供数：B站片库按风格拉取，存为 genre-src-* 供前端题材榜聚合，
    # 同时并入搜索索引（年份门槛照旧，2020 年前不进索引）
    if not ONLY or "bili" in ONLY:
        genre_jobs = [(kind, sid, name)
                      for kind, styles in BILI_GENRE_STYLES.items()
                      for sid, name in styles]
        def run_genre(job):
            kind, sid, name = job
            return kind, sid, name, collect_bili_genre(kind, sid, name)
        with ThreadPoolExecutor(max_workers=6) as pool:
            futures = {pool.submit(run_genre, job): job for job in genre_jobs}
            for future in futures:
                kind, sid, name = futures[future]
                try:
                    _, _, _, items = future.result()
                except Exception as err:  # noqa: BLE001
                    errors.append(f"genre-src bili-{kind}-{sid}: {err}")
                    print(f"[genre] bili-{kind}-{name} FAILED: {err}", flush=True)
                    continue
                for i, it in enumerate(items, 1):
                    it["rank"] = i
                lists[f"genre-src-bili-{kind}-{sid}"] = items
                counts[f"genre-src-bili-{kind}-{sid}"] = len(items)
                add_index(items, "bili")
                print(f"[genre] bili-{kind}-{name}: {len(items)}", flush=True)

    try:
        # 只拉「恐怖」标签：惊悚是另一回事，混进来会把惊悚片顶进恐怖榜
        horror = dedupe_keep_order(collect_bangumi_genre("恐怖"))
        for i, it in enumerate(horror, 1):
            it["rank"] = i
        lists["genre-src-bangumi-horror"] = horror
        counts["genre-src-bangumi-horror"] = len(horror)
        print(f"[genre] bangumi-恐怖: {len(horror)}", flush=True)
    except Exception as err:  # noqa: BLE001
        errors.append(f"genre-src bangumi-horror: {err}")
        print(f"[genre] bangumi-恐怖 FAILED: {err}", flush=True)

    # 跨平台同名互补题材：爱奇艺/海外榜本身不带题材，同名条目在别的
    # 平台/索引有题材就补上（只补空缺，不覆盖平台原标注）。
    # 必须同类型（剧集/电影/动漫分开）且年份对得上（同年或差一年内，
    # 容忍上架年/首播年差异），否则同名不同作会串题材（如真人版与
    # 动漫版同名）。供数榜不作题材来源、也不接受互补（其题材已校验）。
    def genre_candidates():
        cand = {}
        for list_id, items in lists.items():
            if list_id.startswith("genre-src-"):
                continue
            for it in items:
                if it.get("genre") and it.get("title"):
                    key = (it["title"], it.get("kind") or "")
                    cand.setdefault(key, []).append(
                        (it.get("year") or "", it["genre"]))
        for entry in index_pool.values():
            if entry.get("g") and entry.get("t"):
                key = (entry["t"], entry.get("k") or "")
                cand.setdefault(key, []).append((entry.get("y") or "", entry["g"]))
        return cand

    def pick_genre(cand, title, kind, year):
        rows = cand.get((title, kind)) or []
        if not rows:
            return ""
        def year_ok(y):
            if not y or not year:
                return True
            try:
                return abs(int(y) - int(year)) <= 1
            except ValueError:
                return y == year
        exact = [g for y, g in rows if y and year and y == year]
        if exact:
            return exact[0]
        near = {g for y, g in rows if year_ok(y)}
        # 年份对不齐时只在候选题材唯一时才补，多义不补防串
        return near.pop() if len(near) == 1 else ""

    cand = genre_candidates()
    for list_id, items in lists.items():
        if list_id.startswith("genre-src-"):
            continue
        for it in items:
            if not it.get("genre") and it.get("title"):
                g = pick_genre(cand, it["title"], it.get("kind") or "",
                               it.get("year") or "")
                if g:
                    it["genre"] = g
    for entry in index_pool.values():
        if not entry.get("g") and entry.get("t"):
            g = pick_genre(cand, entry["t"], entry.get("k") or "",
                           entry.get("y") or "")
            if g:
                entry["g"] = g

    if not lists and not index_pool:
        raise SystemExit("全部采集失败，保留旧数据文件不覆盖")

    now = datetime.now(BEIJING).isoformat(timespec="seconds")
    (ROOT / "data").mkdir(parents=True, exist_ok=True)
    if lists:
        payload = {"updatedAt": now,
                   "source": "腾讯/爱奇艺/优酷/芒果TV/B站 平台热度榜 + FlixPatrol 海外榜（每类拉满，封顶200）",
                   "counts": counts, "errors": errors, "lists": lists}
        (ROOT / "data" / "platform-rank.json").write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8")
    if index_pool:
        items = sorted(index_pool.values(),
                       key=lambda e: (e["t"]))
        payload = {"updatedAt": now, "count": len(items), "items": items}
        (ROOT / "data" / "search-index.json").write_text(
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
            encoding="utf-8")
    print(f"done: {len(lists)} lists, index {len(index_pool)} entries, "
          f"errors {len(errors)}")


if __name__ == "__main__":
    main()
