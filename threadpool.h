#pragma once
#include<vector>
#include<functional>
#include<thread>
#include<mutex>
#include<queue>
#include<condition_variable>
using namespace std;
template<typename T>
class BlockingQueue {
private:
	queue <T> queue_;
	mutex mtx_;
	condition_variable not_empty_;
	bool nonblock_;//是否阻塞
public:
	BlockingQueue(bool nonblock = false) :nonblock_(nonblock) {};
	void Push(const T& t)
	{
		lock_guard<mutex> gd(mtx_);
		queue_.push(move(t));
		not_empty_.notify_one();
	}
	bool Pop(T& t)
	{
		unique_lock<mutex> lock(mtx_);
		not_empty_.wait(lock, [this] {return !queue_.empty()||nonblock_; });
		if (queue_.empty())return false;

		t = move(queue_.front());
		queue_.pop();
		return true;
	}

	void Cancel()
	{
		lock_guard<mutex> gd(mtx_);
		not_empty_.notify_all();
		nonblock_ = true;
	}
};
class ThreadPool {
private:
	std::vector <std::thread>threads_;//一系列的线程
	BlockingQueue<std::function<void()>> tasks_;//和一个阻塞队列
	void worker_()
	{
		while (true)
		{
			function<void()>task;
			if (!tasks_.Pop(task))break;//如果pop失败，说明线程池被取消了
			task();
		}
	} 
public:
	explicit ThreadPool(int num_threads)
	{
		for (int i = 0; i < num_threads; i++)
		{
			threads_.emplace_back([this]{worker_();});
		}
	}
	~ThreadPool()
	{
		tasks_.Cancel();
		for(auto & thread:threads_)
		{
			if(thread.joinable())
				thread.join();
		}
	}
	template<typename F,typename... Args>
	void Post(F&& f,Args&&... args)
	{
		tasks_.Push(bind(forward<F>(f), forward<Args>(args)...));
	}
};