use rama::http::grpc::{Request, Response, Status};

include!(concat!(env!("OUT_DIR"), "/benchmark.rs"));

pub struct Sum;

impl benchmark_service_server::BenchmarkService for Sum {
    async fn get_sum(&self, req: Request<SumRequest>) -> Result<Response<SumReply>, Status> {
        let sum = req.into_inner();
        Ok(Response::new(SumReply {
            result: sum.a.wrapping_add(sum.b),
        }))
    }
}

pub fn server() -> benchmark_service_server::BenchmarkServiceServer<Sum> {
    benchmark_service_server::BenchmarkServiceServer::new(Sum)
}
