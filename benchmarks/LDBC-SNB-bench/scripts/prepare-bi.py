"""Prepare the LDBC BI validation-day graph for the Datalevin loader."""
import argparse
from pathlib import Path

import duckdb

DAY = "2012-11-29"
STATIC = ("Organisation", "Place", "Tag", "TagClass")
DYNAMIC = (
    "Comment", "Forum", "Forum_hasMember_Person", "Forum_hasTag_Tag",
    "Person", "Person_hasInterest_Tag", "Person_knows_Person",
    "Person_studyAt_University",
    "Person_workAt_Company",
)
DELETES = (
    "Comment", "Post", "Forum", "Person", "Forum_hasMember_Person",
    "Person_knows_Person", "Person_likes_Comment", "Person_likes_Post",
)
EXPORTS = {
    "place": "SELECT id, name, type, PartOfPlaceId FROM Place",
    "organization": "SELECT id, name, type, LocationPlaceId FROM Organisation",
    "tagclass": "SELECT id, name, SubclassOfTagClassId FROM TagClass",
    "tag": "SELECT id, name, TypeTagClassId FROM Tag",
    "person": """SELECT id, firstName, lastName, gender,
                        epoch_ms(creationDate), LocationCityId
                 FROM Person""",
    "interest": "SELECT PersonId, TagId FROM Person_hasInterest_Tag",
    "knows": """SELECT Person1Id, Person2Id, epoch_ms(creationDate)
                FROM Person_knows_Person""",
    "work": "SELECT PersonId, CompanyId, workFrom FROM Person_workAt_Company",
    "study": """SELECT PersonId, UniversityId, classYear
                FROM Person_studyAt_University""",
    "forum": """SELECT id, title, epoch_ms(creationDate), ModeratorPersonId
                FROM Forum""",
    "member": """SELECT ForumId, PersonId, epoch_ms(creationDate)
                 FROM Forum_hasMember_Person""",
    "forum-tag": "SELECT ForumId, TagId FROM Forum_hasTag_Tag",
    "message": """SELECT MessageId, epoch_ms(creationDate), CreatorPersonId,
                         ContainerForumId, RootPostId, ParentMessageId,
                         LocationCountryId, RootPostLanguage, length,
                         content IS NOT NULL
                  FROM Message""",
    "message-tag": """SELECT t.MessageId, t.TagId
                      FROM Message_hasTag_Tag t
                      JOIN Message m USING (MessageId)
                      ORDER BY t.MessageId, t.TagId""",
    "likes": """SELECT PersonId, MessageId FROM Person_likes_Message
                ORDER BY MessageId, PersonId""",
}


def quote(value):
    return "'" + str(value).replace("'", "''") + "'"


def copy_into(db, files, target):
    for path in files:
        db.execute(f"COPY {target} FROM {quote(path)} "
                   "(DELIMITER '|', HEADER, QUOTE '', NULL '')")


def run_script(db, path):
    sql = path.read_text().replace(" WITH (storage = paged)", "")
    db.execute(sql)


def load_group(db, root, area, entities, batch=None):
    def files(entity):
        path = root / area / entity
        if batch:
            path /= f"batch_id={batch}"
        return sorted(path.glob("part-*.csv.gz"))

    for entity in entities:
        print(f"{area}/{entity}", flush=True)
        copy_into(db, files(entity), entity)
        if entity == "Person_knows_Person":
            reverse = f"{entity} (creationDate, Person2Id, Person1Id)"
            copy_into(db, files(entity), reverse)

    for entity in ("Comment_hasTag_Tag", "Post_hasTag_Tag"):
        copy_into(db, files(entity), "Message_hasTag_Tag")
    for entity in ("Person_likes_Comment", "Person_likes_Post"):
        copy_into(db, files(entity), "Person_likes_Message")
    paths = files("Post")
    if paths:
        copy_into(db, paths, "Post")
        db.execute("""
            INSERT INTO Message
            SELECT creationDate, id, id, language, content, imageFile,
                   locationIP, browserUsed, length, CreatorPersonId,
                   ContainerForumId, LocationCountryId, NULL
            FROM Post
        """)
        db.execute("DELETE FROM Post")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data", type=Path, help="BI composite-merged-fk input")
    parser.add_argument("umbra", type=Path, help="Umbra reference directory")
    parser.add_argument("out", type=Path, help="New snapshot directory")
    args = parser.parse_args()
    args.out.mkdir()
    db = duckdb.connect(str(args.out / "snapshot.duckdb"))
    db.execute("SET TimeZone='UTC'; SET memory_limit='10GB'; SET threads=6")
    db.execute("CREATE MACRO FORCEORDER(expr) AS expr")
    for script in ("schema-composite-merged-fk", "schema-delete-candidates"):
        run_script(db, args.umbra / f"ddl/{script}.sql")

    for entity in STATIC:
        copy_into(db, sorted((args.data / "initial_snapshot/static" / entity)
                             .glob("part-*.csv.gz")), entity)
    run_script(db, args.umbra / "dml/create-static-materialized-views.sql")
    load_group(db, args.data, "initial_snapshot/dynamic", DYNAMIC)
    run_script(db, args.umbra / "dml/maintain-views.sql")

    load_group(db, args.data, "inserts/dynamic", DYNAMIC, DAY)
    for entity in DELETES:
        path = args.data / "deletes/dynamic" / entity / f"batch_id={DAY}"
        copy_into(db, sorted(path.glob("part-*.csv.gz")),
                  f"{entity}_Delete_candidates")
    run_script(db, args.umbra / "dml/maintain-views.sql")
    run_script(db, args.umbra / "dml/apply-deletes.sql")
    db.execute("CHECKPOINT")

    for name, select in EXPORTS.items():
        out = quote(args.out / f"{name}.csv")
        db.execute(f"COPY ({select}) TO {out} (DELIMITER '|', HEADER FALSE)")
        count = db.execute(f"SELECT count(*) FROM ({select})").fetchone()[0]
        print(name, count, flush=True)
    (args.out / "ready").touch()


if __name__ == "__main__":
    main()
