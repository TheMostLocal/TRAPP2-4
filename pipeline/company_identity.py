#!/usr/bin/env python3
# ============================================================
#  >>> DESTINATION: TheMostLocal/TRAPP2-ANALYTICS
#  >>> FILE PATH:   pipeline/company_identity.py
#
#  z261 - IS THIS WIKIDATA PROFILE THE COMPANY? The books' monthly company-facts fetch (data/company/<T>.json) looked the
#  ticker STRING up in Wikidata and took the first hit counted as a business: UNH = University of New Hampshire,
#  MS = EgyptAir, KO = University of Copenhagen, BA = British Airways, MET = the Metropolitan Museum of Art - 257 of the
#  614 profiles that could be checked on 12-22. The same rule as the app's companyProfileCheck (app.js):
#    ok  - the book row's website (registrable domain), or the same name once Inc / Corp / Holdings / Group … are set aside,
#          or one name the other's shorter form; matchedBy 'cik' (the SEC's company number) as it is;
#    no  - a university / museum / school / library … (unless the company is one), a company of another country (an
#          offshore holding's home - Ireland, Jersey, Luxembourg, Bermuda … - doesn't count against the same name),
#          any other name, or no book row to check it against.
#  check(row, profile) -> (ok: bool, why: str). Stdlib only.
# ============================================================
import re
import unicodedata

CORP = set(("inc incorporated corp corporation co company companies cos ltd limited plc sa sab de cv ag nv se spa asa ab oyj "
            "group holding holdings the lp llc l p trust class a b c ordinary shares share adr ads").split())
INSTITUTION = re.compile(r"\b(universit\w*|college|school|museum|library|academy|gymnasium|faculty|archive|repository|database|"
                         r"institute|wrestling|rugby|monastery|church|hut|journal|encyclopedia|hospital|orchestra|football|"
                         r"basketball|baseball|cricket|band|album|film|television (?:network|channel|station))\b", re.I)
NAT = {
    "american": "united states", "u s": "united states", "us": "united states", "united states": "united states",
    "canadian": "canada", "british": "united kingdom", "english": "united kingdom", "scottish": "united kingdom",
    "german": "germany", "french": "france", "japanese": "japan", "chinese": "china", "korean": "south korea",
    "south korean": "south korea", "indonesian": "indonesia", "indian": "india", "australian": "australia",
    "swedish": "sweden", "swiss": "switzerland", "dutch": "netherlands", "spanish": "spain", "italian": "italy",
    "czech": "czech republic", "russian": "russia", "brazilian": "brazil", "mexican": "mexico", "israeli": "israel",
    "taiwanese": "taiwan", "danish": "denmark", "finnish": "finland", "norwegian": "norway", "belgian": "belgium",
    "irish": "ireland", "polish": "poland", "turkish": "turkey", "argentine": "argentina", "chilean": "chile",
    "vietnamese": "vietnam", "philippine": "philippines", "thai": "thailand", "malaysian": "malaysia",
    "singaporean": "singapore", "egyptian": "egypt", "saudi": "saudi arabia", "romanian": "romania",
    "ukrainian": "ukraine", "belarusian": "belarus", "austrian": "austria", "greek": "greece", "portuguese": "portugal",
    "hungarian": "hungary", "croatian": "croatia", "south african": "south africa", "nigerian": "nigeria",
    "pakistani": "pakistan", "bangladeshi": "bangladesh", "peruvian": "peru", "colombian": "colombia",
    "venezuelan": "venezuela", "new zealand": "new zealand", "hong kong": "hong kong", "luxembourgish": "luxembourg",
    "bulgarian": "bulgaria", "slovak": "slovakia", "estonian": "estonia", "latvian": "latvia", "lithuanian": "lithuania",
}
NAT_KEYS = sorted(NAT, key=len, reverse=True)
OFFSHORE = {"ireland", "jersey", "luxembourg", "bermuda", "cayman islands", "netherlands", "switzerland", "united kingdom",
            "bahamas", "marshall islands", "panama", "british virgin islands", "guernsey", "isle of man", "curacao", "monaco",
            "singapore", "hong kong", "liberia", "cyprus", "malta", "gibraltar"}


def plain(s):
    s = unicodedata.normalize("NFKD", "" if s is None else str(s))
    s = "".join(ch for ch in s if not unicodedata.combining(ch)).lower().replace("&", " and ")
    return re.sub(r"[^a-z0-9 ]", " ", s)


def core(name):
    return " ".join(t for t in plain(name).split() if t not in CORP)


def domain(u):
    h = re.sub(r"^[a-z]+://", "", ("" if u is None else str(u)).strip().lower()).split("/")[0]
    if not h or h == "none":
        return ""
    p = [x for x in h.split(".") if x]
    if p and p[0] == "www":
        p = p[1:]
    if len(p) >= 3 and p[-2] in ("co", "com", "ac", "gov", "org", "ne", "or", "edu") and len(p[-1]) == 2:
        return ".".join(p[-3:])
    return ".".join(p[-2:])


def nationality(desc):
    d = " ".join(plain(desc).split())
    for k in NAT_KEYS:
        if d == k or d.startswith(k + " "):
            return NAT[k]
    return None


def check(row, wd):
    """(ok, why) - is the profile `wd` ({name, description, website, matchedBy?}) the company of the book row `row`
    ({name, web_url | website, country, industry})?"""
    if not isinstance(wd, dict):
        return False, "no profile"
    if wd.get("matchedBy") == "cik":
        return True, "SEC company number"
    row = row if isinstance(row, dict) else {}
    row_name = row.get("name") or row.get("companyName") or row.get("company_name")
    if not row_name:
        return False, "no book row to check it against"
    rn, wn = core(row_name), core(wd.get("name"))
    desc = "" if wd.get("description") is None else str(wd.get("description"))
    dr, dw = domain(row.get("web_url") or row.get("website") or row.get("url")), domain(wd.get("website"))
    if dr and dw and dr == dw:
        return True, "same website"
    if desc and desc != "None" and INSTITUTION.search(desc) and not INSTITUTION.search(f"{row_name} {row.get('industry') or ''}"):
        return False, f"it describes '{desc}'"
    same = bool(rn and wn and rn == wn)
    a, b = (rn, wn) if len(rn) <= len(wn) else (wn, rn)
    shorter = bool(a and len(a) >= 4 and b.startswith(a + " "))
    nat, rc = nationality(desc), " ".join(plain(row.get("country")).split())
    if nat and rc and nat != rc and not (same and (nat in OFFSHORE or rc in OFFSHORE)):
        return False, f"a company of {nat}; the listing's is {rc}"
    if same:
        return True, "same name"
    if shorter:
        return True, "same name (shorter form)"
    return False, f"another name ('{wd.get('name')}' for '{row_name}')"
