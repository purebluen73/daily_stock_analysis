import json, os
CONCEPT_DB_FILE = os.path.join(os.path.dirname(__file__), "concept_db.json")

def load_concept_db():
    if os.path.exists(CONCEPT_DB_FILE):
        try:
            with open(CONCEPT_DB_FILE, "r", encoding="utf-8") as f:
                return json.load(f)
        except: return {}
    return {}

def save_concept_db(db):
    with open(CONCEPT_DB_FILE, "w", encoding="utf-8") as f:
        json.dump(db, f, ensure_ascii=False, indent=2)

def update_concepts(stock_concepts):
    db = load_concept_db()
    updated = 0
    for code, concept in stock_concepts.items():
        if not concept: continue
        code = str(code)
        if code not in db: db[code] = []
        concepts = [c.strip() for c in concept.split("/") if c.strip()]
        for c in concepts:
            if c not in db[code]:
                db[code].append(c)
                updated += 1
    if updated > 0:
        save_concept_db(db)
        print(f"概念库更新: +{updated} 条新映射")
    return db

def get_concept_tag(code):
    db = load_concept_db()
    code = str(code)
    if code in db and db[code]:
        return "【" + "/".join(db[code][:3]) + "】"
    return ""

