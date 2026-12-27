
import core  # MUST stay first

import db_mongo as db

def main():
    messages = db.col()
    links = db.links()

    total_messages = messages.count_documents({})

    total_unique_links = links.count_documents({})

    pending = messages.count_documents({
        "status": "PENDING"
    })

    indexed = messages.count_documents({
        "status": "INDEXED"
    })

    duplicates = messages.count_documents({
        "status": "SKIPPED_DUPLICATE"
    })

    processing = messages.count_documents({
        "status": "PROCESSING"
    })

    successful = messages.count_documents({
        "status": "SUCCESS"
    })

    with_media = links.count_documents({
        "media_msg_id": {
            "$exists": True,
            "$nin": [None, ""]
        }
    })

    print("\n" + "=" * 40)
    print("       TERABOX DATABASE REPORT")
    print("=" * 40)

    print(f"Total Messages    : {total_messages}")
    print(f"Unique Links      : {total_unique_links}")
    print(f"Pending Queue     : {pending}")
    print(f"Indexed           : {indexed}")
    print(f"Duplicates        : {duplicates}")
    print(f"Processing        : {processing}")
    print(f"Successful        : {successful}")

    print("-" * 40)

    print(f"Links with Media  : {with_media}")
    print(f"Links without Media: {total_unique_links - with_media}")

    print("=" * 40)
    print("Database check completed!")
    
if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"Database Error: {e}")
