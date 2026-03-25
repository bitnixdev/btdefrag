use lava_torrent::torrent::v1::Torrent;

/// Interior piece hash information for a file within a torrent.
#[derive(Debug, Clone)]
pub struct FilePieceInfo {
    pub path: String,
    pub size: i64,
    pub piece_length: i64,
    /// SHA-1 hashes of pieces fully interior to this file.
    pub interior_piece_hashes: Vec<[u8; 20]>,
}

/// Compute interior piece info for all files in a torrent.
/// A piece is "interior" when the file fully covers that piece.
pub fn compute_file_piece_info(torrent: &Torrent) -> Vec<FilePieceInfo> {
    let piece_length = torrent.piece_length;
    let all_pieces: Vec<[u8; 20]> = torrent.pieces.iter().map(|p| unwrap_piece(p)).collect();

    if let Some(ref files) = torrent.files {
        let mut result = Vec::new();
        let mut global_piece_idx = 0usize;
        let mut file_offset = 0i64;

        for file in files {
            let mut interior_hashes = Vec::new();

            if file_offset >= file.length {
                file_offset -= file.length;
                continue;
            }

            // Consume interior pieces
            while file.length - file_offset >= piece_length {
                if global_piece_idx < all_pieces.len() {
                    interior_hashes.push(all_pieces[global_piece_idx]);
                    global_piece_idx += 1;
                }
                file_offset += piece_length;
            }

            result.push(FilePieceInfo {
                path: file.path.to_string_lossy().into_owned(),
                size: file.length,
                piece_length,
                interior_piece_hashes: interior_hashes,
            });

            // Handle cross-file boundary piece
            if file.length - file_offset > 0 {
                file_offset = piece_length - (file.length - file_offset);
                global_piece_idx += 1;
            }
        }
        result
    } else {
        // Single file torrent -- all pieces are interior
        vec![FilePieceInfo {
            path: torrent.name.clone(),
            size: torrent.length,
            piece_length,
            interior_piece_hashes: all_pieces,
        }]
    }
}

/// Compute interior piece info for a candidate torrent from database data.
/// `files` is sorted by index, `pieces_blob` is the concatenated SHA-1 hashes.
pub fn compute_candidate_piece_info(
    piece_length: i64,
    pieces_blob: &[u8],
    files: &[(i32, String, i64)], // (index, path, size)
    target_path: &str,
    target_size: i64,
) -> Option<FilePieceInfo> {
    let total_pieces = pieces_blob.len() / 20;
    let mut global_piece_idx = 0usize;
    let mut file_offset = 0i64;

    for (_, path, size) in files {
        let mut interior_hashes = Vec::new();

        if file_offset >= *size {
            file_offset -= *size;
            continue;
        }

        while *size - file_offset >= piece_length {
            if global_piece_idx < total_pieces {
                let start = global_piece_idx * 20;
                let mut hash = [0u8; 20];
                hash.copy_from_slice(&pieces_blob[start..start + 20]);
                interior_hashes.push(hash);
                global_piece_idx += 1;
            }
            file_offset += piece_length;
        }

        if *size == target_size && path == target_path {
            return Some(FilePieceInfo {
                path: path.clone(),
                size: *size,
                piece_length,
                interior_piece_hashes: interior_hashes,
            });
        }

        // Cross-file boundary
        if *size - file_offset > 0 {
            file_offset = piece_length - (*size - file_offset);
            global_piece_idx += 1;
        }
    }
    None
}

fn unwrap_piece(piece: &[u8]) -> [u8; 20] {
    let mut array = [0u8; 20];
    array.copy_from_slice(&piece[..20]);
    array
}
