- 重点关注任务队列的send和receive
- task包含了task_sender的引用

- 重点理解对执行的影响

```rust

// 分析以下三种情况

TimerFuture::new(duration); 

TimerFuture::new(duration).await;

// TimerFuture::new(duration).await; 
```

- Rust异步配套代码： <https://course.rs/advance/async/future-excuting.html>
