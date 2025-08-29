#pragma once
#include<thread>
#include<vector>
#include<functional>
#include<queue>
#include<mutex>
#include<condition_variable>
#include<atomic>
using namespace std;

template<typename T>
class BlockingQueue
{
private:
	queue<T>tasks_;
	mutex mtx_;
	atomic<bool> nonblock_ = false;
	condition_variable not_empty_;

public:
	bool Pop(T& t)
	{
		unique_lock<mutex> lock(mtx_);
		not_empty_.wait(lock, [this] {return !tasks_.empty() || nonblock_; });
		if (tasks_.empty())return false;

		t=move(tasks_.front());
		tasks_.pop();
		return true;
	}

	void Push(const T& t)//如果不加上const就只能接受左值对象，加上const才能接受右值和左值，bind传入的匿名函数是一个临时对象
	{
		lock_guard<mutex> gd(mtx_);
		tasks_.push(move(t));
		not_empty_.notify_one();
	}

	void Cancel()
	{
		lock_guard<mutex> gd(mtx_);
		nonblock_ = true;
		not_empty_.notify_all();
	}
};

class ThreadPool
{
private:
	vector<thread>threads_;
	BlockingQueue<function<void()>> queue_;

	void worker_()
	{
		while (true)
		{
			function<void()> task;
			if (!queue_.Pop(task))break;
			task();
		}
	}
public:
	ThreadPool(int num_threads)
	{
		for (int i = 0; i < num_threads; i++)threads_.emplace_back([this] {worker_(); });
	}

	//因为不知道要传入什么样的函数和参数，所以用模板类和可变参数模板
	template<typename F,typename... Args>
	void Post(F&& f, Args&&... args)
	{
		queue_.Push(bind(forward<F>(f), forward<Args>(args) ...));
	}

	~ThreadPool()
	{
		queue_.Cancel();
		for (auto& thread : threads_)
		{
			if (thread.joinable())
				thread.join();
		}

	}
};