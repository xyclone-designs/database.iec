using XycloneDesigns.Apis.IEC.Tables;

namespace SQLite
{
    public class SQLiteIECConnection : SQLiteConnection
    {
        public SQLiteIECConnection(SQLiteConnectionString connectionString) : base(connectionString)
        {
            Build();
        }
        public SQLiteIECConnection(string databasePath, bool storeDateTimeAsTicks = true) : base(databasePath, storeDateTimeAsTicks)
        {
            Build();
        }
        public SQLiteIECConnection(string databasePath, SQLiteOpenFlags openFlags, bool storeDateTimeAsTicks = true) : base(databasePath, openFlags, storeDateTimeAsTicks)
        {
            Build();
        }

        private void Build()
        {
            CreateTable<Ballot>();
            CreateTable<ElectoralEvent>();
            CreateTable<Party>();
            CreateTable<VotingDistrict>();
            CreateTable<Ward>();
        }
    }
}
