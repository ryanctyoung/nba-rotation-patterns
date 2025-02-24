import pickle
from datetime import date, timedelta


def store_date(end_date):
    if end_date is None or end_date == '':
        return
    db = {'last_modified': end_date}

    # It's important to use binary mode
    dbFile = open('../../pickle/date_last_completed', 'wb')

    # source, destination
    pickle.dump(db, dbFile)
    dbFile.close()


def load_date():
    # for reading also binary mode is important
    dbfile = open('../../pickle/date_last_completed', 'rb')
    db = pickle.load(dbfile)
    last_modified = db['last_modified']
    dbfile.close()
    return last_modified

if __name__ == '__main__':
    store_date('2023-10-20')