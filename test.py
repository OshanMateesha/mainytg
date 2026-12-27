import core  # MUST stay first
import sys

import db_mongo as db


def main():
    col = db.col()
    query = {"status": "INDEXED"}   # duplicates වලට අත තියන්නේ නෑ

    limit = int(sys.argv[1]) if len(sys.argv) > 1 else 0
    ids = [d["_id"] for d in col.find(query, {"_id": 1}).sort("_id", 1).limit(limit)]

    print(f"PENDING කරන්න යන ගණන: {len(ids)}")
    if input("YES ලියන්න: ").strip() != "YES":
        print("නවත්තුවා.")
        return

    total = 0
    for i in range(0, len(ids), 5000):
        res = col.update_many(
            {"_id": {"$in": ids[i:i + 5000]}, "status": "INDEXED"},
            {"$set": {"status": "PENDING", "priority": 0}},
        )
        total += res.modified_count

    print(f"✅ PENDING කළා: {total}")


if __name__ == "__main__":
    main()