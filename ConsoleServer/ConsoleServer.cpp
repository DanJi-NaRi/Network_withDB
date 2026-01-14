#include <boost/asio.hpp>
#include <iostream>
#include <unordered_map>
#include <vector>
#include <deque>
#include <memory>
#include <sstream>
#include <array>
#include <string>
#include "sqlite3.h"

using boost::asio::ip::tcp;


bool search_name(std::string name, int& outUserId);
bool IsUserAlreadyOnline(int userId);
void InsertLoginSession(int userId);
void UpdateLogoutSession(int userId);

// =====================================================
// Database
// =====================================================

sqlite3* g_DB = nullptr;

bool InitDatabase()
{
    if (sqlite3_open("sampleDB.db", &g_DB) != SQLITE_OK)
    {
        std::cerr << "Failed to open database\n";
        return false;
    }
    return true;
}

void ShutdownDatabase()
{
    if (g_DB)
        sqlite3_close(g_DB);

    g_DB = nullptr;
}

// =====================================================
// World State
// =====================================================
struct Block
{
    int key; // sessionKey
    int x;
    int z;
};

std::unordered_map<int, Block> g_Blocks;
int g_NextSessionKey = 1;

// forward
class Session;
std::vector<std::shared_ptr<Session>> g_Sessions;

void Broadcast(const std::string& msg);

// =====================================================
// Session
// =====================================================
class Session : public std::enable_shared_from_this<Session>
{
public:
    Session(tcp::socket socket)
        : m_Socket(std::move(socket))
        , m_SessionKey(g_NextSessionKey++)
    {
    }


    void Start()
    {
        // 1. 세션 키 할당
        Send("ASSIGN " + std::to_string(m_SessionKey) + "\n");

        // 2. 현재 월드 스냅샷 전송
        SendSnapshot();

        DoRead();
    }

    void Send(const std::string& msg)
    {
        auto self = shared_from_this();
        boost::asio::post(
            m_Socket.get_executor(),
            [this, self, msg]()
            {
                bool writing = !m_WriteQueue.empty();
                m_WriteQueue.push_back(msg);
                if (!writing)
                    DoWrite();
            });
    }

private:
    // -------------------------
    // Snapshot
    // -------------------------
    void SendSnapshot()
    {
        Send("SNAPSHOT_BEGIN\n");

        for (auto& [key, b] : g_Blocks)
        {
            Send(
                "SPAWN " +
                std::to_string(b.key) + " " +
                std::to_string(b.x) + " " +
                std::to_string(b.z) + "\n");
        }

        Send("SNAPSHOT_END\n");
    }

    // -------------------------
    // Read
    // -------------------------
    void DoRead()
    {
        auto self = shared_from_this();
        m_Socket.async_read_some(
            boost::asio::buffer(m_ReadBuf),
            [this, self](boost::system::error_code ec, std::size_t len)
            {
                if (ec)
                {
                    std::cout << "[DISCONNECT] sessionKey=" << m_SessionKey << "\n";

                    if (m_LoggedIn)
                    {
                        // [TODO] 무엇을 해야 할까요?
                        UpdateLogoutSession(m_UserId);
                        m_LoggedIn = false;

                        std::cout << "[LOGOUT] userId=" << m_UserId << "\n";

                        m_UserId = -1;

                        // 세션 목록에서 제거
                        g_Sessions.erase(
                            std::remove(
                                g_Sessions.begin(),
                                g_Sessions.end(),
                                self),
                            g_Sessions.end());
                    }

                    return;
                }

                m_Incoming.append(m_ReadBuf.data(), len);

                std::size_t pos;
                while ((pos = m_Incoming.find('\n')) != std::string::npos)
                {
                    std::string line = m_Incoming.substr(0, pos);
                    m_Incoming.erase(0, pos + 1);
                    HandleCommand(line);
                }

                DoRead();
            });
    }

    // -------------------------
    // Command handling
    // -------------------------
    void HandleCommand(const std::string& line)
    {
        std::istringstream iss(line);
        std::string cmd;
        iss >> cmd;

        // =========================
        // SPAWN <cellX> <cellZ>
        // =========================
        if (cmd == "SPAWN")
        {
            int x, z;
            iss >> x >> z;

            // 세션당 1회만 허용
            if (g_Blocks.find(m_SessionKey) != g_Blocks.end())
                return;

            Block b;
            b.key = m_SessionKey;
            b.x = x;
            b.z = z;

            g_Blocks[m_SessionKey] = b;

            std::cout << "[SPAWN] key=" << m_SessionKey
                << " (" << x << "," << z << ")\n";

            Broadcast(
                "SPAWN " +
                std::to_string(b.key) + " " +
                std::to_string(b.x) + " " +
                std::to_string(b.z) + "\n");
        }

        // =========================
        // MOVE <cellX> <cellZ>
        // =========================
        else if (cmd == "MOVE")
        {
            int x, z;
            iss >> x >> z;

            auto it = g_Blocks.find(m_SessionKey);
            if (it == g_Blocks.end())
                return; // 아직 SPAWN 안 됨

            it->second.x = x;
            it->second.z = z;

            std::cout << "[MOVE] key=" << m_SessionKey
                << " (" << x << "," << z << ")\n";

            Broadcast(
                "MOVE " +
                std::to_string(m_SessionKey) + " " +
                std::to_string(x) + " " +
                std::to_string(z) + "\n");
        }
       // =========================
       // 로그인
       // =========================
        else if (cmd == "LOGIN")
        {
            std::string name;
            iss >> name;

            if (m_UserId != -1) 
            {
				Send("Already Login (another ID) - LOGIN_FAIL\n");
				return;
            }

            // [TODO] 무엇을 해야 할까요?
            // 1. 사용자 이름으로 사용자 ID 조회
            // 2. 이미 로그인된 사용자 여부 확인
            // 3. 로그인 세션 삽입

            
            std::cout << "[LOGIN] name=" << name << "\n";


            if (!search_name(name, m_UserId)) 
            {
				Send("LOGIN_FAIL\n");
				return;
            }

			if (IsUserAlreadyOnline(m_UserId))
			{
				Send("Already Login (same ID) - LOGIN_FAIL\n");
				return;
			}

			InsertLoginSession(m_UserId);

            m_LoggedIn = true;

            Send("LOGIN_OK\n");
        }

		else if (cmd == "LOGOUT") // 로그아웃임
		{

			if (!IsUserAlreadyOnline(m_UserId))
			{
				Send("non Login - LOGOUT_FAIL\n");
				return;
			}

            UpdateLogoutSession(m_UserId);

			m_LoggedIn = false;
            m_UserId = -1;

			Send("LOGOUT OK\n");
		}
    }

    // -------------------------
    // Write
    // -------------------------
    void DoWrite()
    {
        auto self = shared_from_this();
        boost::asio::async_write(
            m_Socket,
            boost::asio::buffer(m_WriteQueue.front()),
            [this, self](boost::system::error_code ec, std::size_t)
            {
                if (ec)
                    return;

                m_WriteQueue.pop_front();
                if (!m_WriteQueue.empty())
                    DoWrite();
            });
    }

private:
    tcp::socket m_Socket;
    int m_SessionKey;

    std::array<char, 1024> m_ReadBuf;
    std::string m_Incoming;
    std::deque<std::string> m_WriteQueue;

    int m_UserId = -1;
    bool m_LoggedIn = false;

};

// =====================================================
// Broadcast helper
// =====================================================
void Broadcast(const std::string& msg)
{
    for (auto& s : g_Sessions)
        s->Send(msg);
}

// =====================================================
// Accept loop
// =====================================================
void DoAccept(tcp::acceptor& acceptor)
{
    acceptor.async_accept(
        [&](boost::system::error_code ec, tcp::socket socket)
        {
            if (!ec)
            {
                std::cout << "[CONNECT]\n";
                auto session = std::make_shared<Session>(std::move(socket));
                g_Sessions.push_back(session);
                session->Start();
            }
            DoAccept(acceptor);
        });
}

// =====================================================
// main
// =====================================================
int main()
{
    try
    {
        InitDatabase();

        boost::asio::io_context io;
        tcp::acceptor acceptor(io, tcp::endpoint(tcp::v4(), 8080));

        std::cout << "Server started on port 8080\n";
        DoAccept(acceptor);

        io.run();
    }
    catch (const std::exception& e)
    {
        std::cerr << "Server exception: " << e.what() << "\n";
    }

    ShutdownDatabase();

    return 0;
}


bool search_name(std::string name, int& outUserId)
{
	const char* sql = "SELECT user_id FROM TB_User WHERE name = ?;";
	sqlite3_stmt* stmt = nullptr;

	// 1. Prepare
	if (sqlite3_prepare_v2(g_DB, sql, -1, &stmt, nullptr) != SQLITE_OK) {
		std::cerr << "[SQL PREPARE ERROR] " << sqlite3_errmsg(g_DB) << "\n";
		return false;
	}

	// 2. Bind 
	if (sqlite3_bind_text(stmt, 1, name.c_str(), -1, SQLITE_TRANSIENT) != SQLITE_OK) {
		std::cerr << "[SQL BIND ERROR] " << sqlite3_errmsg(g_DB) << "\n";
		sqlite3_finalize(stmt);
		return false;
	}

	bool found = false;
	// 3. Step
	int stepRc = sqlite3_step(stmt);
	if (stepRc == SQLITE_ROW) {
		outUserId = sqlite3_column_int(stmt, 0);
		found = true;
	}
	else if (stepRc != SQLITE_DONE) {
		// 에러 발생 시 처리
		std::cerr << "[SQL STEP ERROR] " << sqlite3_errmsg(g_DB) << "\n";
	}

	// 4. Finalize
	sqlite3_finalize(stmt);

	return found;

}

void InsertLoginSession(int userId)
{
	const char* sql =
		"INSERT INTO TB_UserSession(user_id, login_time) "
		"VALUES (?, strftime('%s','now'));";

	sqlite3_stmt* stmt = nullptr;
	sqlite3_prepare_v2(g_DB, sql, -1, &stmt, nullptr);
	sqlite3_bind_int(stmt, 1, userId);

	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
}

bool IsUserAlreadyOnline(int userId)
{
	const char* sql =
		"SELECT COUNT(*) FROM TB_UserSession "
		"WHERE user_id = ? AND logout_time IS NULL;";

	sqlite3_stmt* stmt = nullptr;
	sqlite3_prepare_v2(g_DB, sql, -1, &stmt, nullptr);
	sqlite3_bind_int(stmt, 1, userId);

	bool online = false;
	if (sqlite3_step(stmt) == SQLITE_ROW)
	{
		online = sqlite3_column_int(stmt, 0) > 0;
	}

	sqlite3_finalize(stmt);
	return online;
}

void UpdateLogoutSession(int userId)
{
	const char* sql =
		"UPDATE TB_UserSession "
		"SET logout_time = strftime('%s','now') "
		"WHERE user_id = ? AND logout_time IS NULL;";

	sqlite3_stmt* stmt = nullptr;
	sqlite3_prepare_v2(g_DB, sql, -1, &stmt, nullptr);
	sqlite3_bind_int(stmt, 1, userId);

	sqlite3_step(stmt);
	sqlite3_finalize(stmt);
}